/* -------------------------------------------------------------------------
 *
 * activetable.c
 *
 * This code is responsible for detecting active table for databases
 *
 * Copyright (C) 2013, PostgreSQL Global Development Group
 *
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"

#include "access/heapam.h"
#include "access/genam.h"
#include "access/relation.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/htup_details.h"
#include "catalog/indexing.h"
#include "catalog/heap.h"
#include "catalog/namespace.h"
#include "catalog/pg_class.h"
#include "catalog/pg_type.h"
#include "common/hashfn.h"
#include "miscadmin.h"
#include "storage/shmem.h"
#include "storage/smgr.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/relfilenodemap.h"
#include "utils/syscache.h"

#include "activetable.h"
#include "pg_utils.h"

HTAB *active_tables_map = NULL;
static smgrcreate_hook_type prev_smgrcreate_hook = NULL;
static smgrextend_hook_type prev_smgrextend_hook = NULL;
static smgrtruncate_hook_type prev_smgrtruncate_hook = NULL;
static smgrdounlinkall_hook_type prev_smgrdounlinkall_hook = NULL;
static void active_table_hook_smgrcreate(SMgrRelation reln,
							  ForkNumber forknum,
							  bool isRedo);
static void active_table_hook_smgrextend(SMgrRelation reln,
							  ForkNumber forknum,
							  BlockNumber blocknum,
							  char *buffer,
							  bool skipFsync);
static void active_table_hook_smgrtruncate(SMgrRelation reln,
							  ForkNumber *forknum,
							  int nforks,
							  BlockNumber *nblocks);
static void active_table_hook_smgrunlink(SMgrRelation *reln,
                              int nrels,
                              bool isRedo);

static void report_active_table_SmgrStat(SMgrRelation reln, ActiveType at);
static void report_active_table_relation_internal(RelFileNode *node,
												  Oid namespaceoid,
												  Oid owneroid,
												  ActiveType at);
static HTAB* get_active_tables_stats(void);
static HTAB* get_all_tables_stats(void);
static bool lookup_rel_namespace_owner(RelFileNode *node, Oid *namespaceoid,
									   Oid *owneroid);
static Oid get_rel_oid(Oid reltablespace, Oid relfilenode);

void init_active_table_hook(void);
void init_shm_worker_active_tables(void);
void init_lock_active_tables(void);
HTAB* pg_fetch_active_tables(bool);

/*
 * Register smgr hook to detect active table.
 */
void
init_active_table_hook(void)
{
	prev_smgrcreate_hook = smgrcreate_hook;
	smgrcreate_hook = active_table_hook_smgrcreate;

	prev_smgrextend_hook = smgrextend_hook;
	smgrextend_hook = active_table_hook_smgrextend;

	prev_smgrtruncate_hook = smgrtruncate_hook;
	smgrtruncate_hook = active_table_hook_smgrtruncate;

	prev_smgrdounlinkall_hook = smgrdounlinkall_hook;
	smgrdounlinkall_hook = active_table_hook_smgrunlink;
}

static void
active_table_hook_smgrcreate(SMgrRelation reln,
							  pg_attribute_unused() ForkNumber forknum,
							  pg_attribute_unused() bool isRedo)
{
	/* Record relation creation so the worker can refresh its size later. */
	report_active_table_SmgrStat(reln, AT_CREATE);
}

/*
 * smgr extend hook used to mark relations whose on-disk size may grow.
 */
static void
active_table_hook_smgrextend(SMgrRelation reln,
							  pg_attribute_unused() ForkNumber forknum,
							  pg_attribute_unused() BlockNumber blocknum,
							  pg_attribute_unused() char *buffer,
							  pg_attribute_unused() bool skipFsync)
{
	/* Only the relfilenode is needed here; the worker computes the size. */
	report_active_table_SmgrStat(reln, AT_EXTEND);
}

/*
 * smgr truncate hook used to mark relations whose size must be recalculated.
 */
static void
active_table_hook_smgrtruncate(SMgrRelation reln,
							  pg_attribute_unused() ForkNumber *forknum,
							  pg_attribute_unused() int nforks,
							  pg_attribute_unused() BlockNumber *nblocks)
{
	/* Truncation is treated as a size-changing active-table event. */
	report_active_table_SmgrStat(reln, AT_TRUNCATE);
}

/*
 * smgr unlink hook used to mark one or more relations as removed.
 */
static void active_table_hook_smgrunlink(SMgrRelation *reln,
                                         pg_attribute_unused() int nrels,
                                         pg_attribute_unused() bool isRedo)
{
	int i;

	for (i = 0; i < nrels; i++)
	{
		report_active_table_SmgrStat(reln[i], AT_UNLINK);
	}
}

/*
 * Report an active relation when the caller can provide namespace and owner
 * information that may not be visible through pg_class yet.
 */
void
report_active_table_relation(Relation rel, ActiveType at)
{
	SMgrRelation smgr;

	if (rel == NULL || rel->rd_rel == NULL)
		return;

	smgr = RelationGetSmgr(rel);
	report_active_table_relation_internal(&smgr->smgr_rnode.node,
										  rel->rd_rel->relnamespace,
										  rel->rd_rel->relowner,
										  at);
}

/*
 * Init active_tables_map shared memory
 */
void
init_shm_worker_active_tables(void)
{
	HASHCTL ctl;
	memset(&ctl, 0, sizeof(ctl));

	ctl.keysize = sizeof(RelFileNode);
	ctl.entrysize = sizeof(DiskQuotaActiveTableEntry);
	ctl.hash = tag_hash;

	active_tables_map = ShmemInitHash ("active_tables",
										diskquota_max_active_tables,
										diskquota_max_active_tables,
										&ctl,
										HASH_ELEM | HASH_FUNCTION);
}

/*
 * Fetch active table file size statistics.
 * If force is true, then fetch all the tables.
 */
HTAB* pg_fetch_active_tables(bool force)
{
	if (force)
	{
		return get_all_tables_stats();
	}
	else
	{
		return get_active_tables_stats();
	}
}

/*
 * Get the table size statistics for all the tables
 */
static HTAB* 
get_all_tables_stats()
{
	HTAB *local_table_stats_map = NULL;
	HASHCTL ctl;
	HeapTuple tuple;
	Relation classRel;
	TableScanDesc relScan;

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(RelFileNode);
	ctl.entrysize = sizeof(DiskQuotaActiveTableEntry);
	ctl.hcxt = CurrentMemoryContext;
	ctl.hash = tag_hash;

	local_table_stats_map = hash_create("local table map with table size info",
								1024,
								&ctl,
								HASH_ELEM | HASH_CONTEXT | HASH_FUNCTION);
	
	classRel = table_open(RelationRelationId, AccessShareLock);
	relScan = table_beginscan_catalog(classRel, 0, NULL);

	while ((tuple = heap_getnext(relScan, ForwardScanDirection)) != NULL)
	{
		Oid relOid;
		DiskQuotaActiveTableEntry *entry;
		RelFileNode node;
		int64 tablesize;

		Form_pg_class classForm = (Form_pg_class) GETSTRUCT(tuple);
		if (classForm->relkind != RELKIND_RELATION &&
				classForm->relkind != RELKIND_MATVIEW)
			continue;
		relOid = classForm->oid;

		/* ignore system table*/
		if (relOid < FirstNormalObjectId)
			continue;

		if (classForm->reltablespace == 0)
		{
			/* 
			 * reltablespace = 0 means it uses default table space, so assign it by MyDatabaseTableSpace
			 * as the relfilenode spcNode is not zero when it is in default table space.
			 */
			node.spcNode = MyDatabaseTableSpace;
		}
		else
		{
			node.spcNode = classForm->reltablespace;
		}
		node.dbNode = MyDatabaseId;
		node.relNode = classForm->relfilenode;

		if (!diskquota_get_table_size_by_oid(relOid, &tablesize))
			continue;

		/* Store a full snapshot entry keyed by the storage relfilenode. */
		entry = (DiskQuotaActiveTableEntry *) hash_search(local_table_stats_map, &node, HASH_ENTER, NULL);

		entry->node = node;
		entry->type = AT_EXTEND;
		entry->tablesize = tablesize;

	}

	table_endscan(relScan);
	table_close(classRel, AccessShareLock);

    return local_table_stats_map;	
}
/**
 * Get local active table with table oid and table size info.
 * This function first copies active table map from shared memory 
 * to local active table map with refilenode info. Then traverses
 * the local map and find corresponding table oid and table file 
 * size. Finnaly stores them into local active table map and return.
 */
static HTAB* 
get_active_tables_stats()
{
	HASHCTL ctl;
	HTAB *local_active_table_file_map = NULL;
	HTAB *local_active_table_stats_map = NULL;
	HASH_SEQ_STATUS iter;
	DiskQuotaActiveTableFileEntry *active_table_file_entry;
	DiskQuotaActiveTableEntry *active_table_entry;

	Oid relOid;

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(RelFileNode);
	ctl.entrysize = sizeof(DiskQuotaActiveTableFileEntry);
	ctl.hcxt = CurrentMemoryContext;
	ctl.hash = tag_hash;

	local_active_table_file_map = hash_create("local active table map with relfilenode info",
								1024,
								&ctl,
								HASH_ELEM | HASH_CONTEXT | HASH_FUNCTION);

	/* Move active table from shared memory to local active table map */
	LWLockAcquire(diskquota_locks.active_table_lock, LW_EXCLUSIVE);

	hash_seq_init(&iter, active_tables_map);

	while ((active_table_file_entry = (DiskQuotaActiveTableFileEntry *) hash_seq_search(&iter)) != NULL)
	{
		bool  found;
		DiskQuotaActiveTableFileEntry *entry;

		if (active_table_file_entry->node.dbNode != MyDatabaseId)
		{
			continue;
		}

		/* Add the active table entry into local hash table*/
		entry = hash_search(local_active_table_file_map, &active_table_file_entry->node, HASH_ENTER, &found);
		*entry = *active_table_file_entry;
		hash_search(active_tables_map, &active_table_file_entry->node, HASH_REMOVE, &found);
	}

	LWLockRelease(diskquota_locks.active_table_lock);

	memset(&ctl, 0, sizeof(ctl));
	ctl.keysize = sizeof(RelFileNode);
	ctl.entrysize = sizeof(DiskQuotaActiveTableEntry);
	ctl.hcxt = CurrentMemoryContext;
	ctl.hash = tag_hash;

	local_active_table_stats_map = hash_create("local active table map with relfilenode info",
								1024,
								&ctl,
								HASH_ELEM | HASH_CONTEXT | HASH_FUNCTION);

	/* traverse local active table map and calculate their file size. */
	hash_seq_init(&iter, local_active_table_file_map);
	/* scan whole local map, get the oid of each table and calculate the size of them */
	while ((active_table_file_entry = (DiskQuotaActiveTableFileEntry *) hash_seq_search(&iter)) != NULL)
	{
		bool found;
		Oid namespaceoid;
		Oid owneroid;

			/* Convert raw storage events into quota model updates. */
			switch (active_table_file_entry->tablestatus)
			{
				case TABLE_COMMIT_CREATE:
				case TABLE_COMMIT_CHANGE:
					relOid = get_rel_oid(active_table_file_entry->node.spcNode,
					                    active_table_file_entry->node.relNode);
					if (relOid != InvalidOid) {
						int64 tablesize;

						if (!diskquota_get_table_size_by_oid(relOid, &tablesize))
						{
							active_table_file_entry->ispushedback = true;
							break;
						}

						active_table_entry = hash_search(local_active_table_stats_map, &active_table_file_entry->node,
						                                 HASH_ENTER, &found);
						active_table_entry->node = active_table_file_entry->node;
						active_table_entry->tablesize = tablesize;
						active_table_entry->type = AT_EXTEND;
						hash_search(local_active_table_file_map, &active_table_file_entry->node, HASH_REMOVE, NULL);
					} else {
					active_table_file_entry->ispushedback = true;
				}
				break;
			case TABLE_IN_TRANSX_CHANGE:
			case TABLE_IN_TRANSX_CREATE:
				namespaceoid = active_table_file_entry->inXnamespace;
				owneroid = active_table_file_entry->inXowner;

				/*
				 * Relation-aware callers can store owner/namespace before the
				 * catalog lookup succeeds. Fall back to pg_class only when that
				 * transaction-local metadata was not captured.
				 */
				if (!OidIsValid(namespaceoid) || !OidIsValid(owneroid))
				{
					if (!lookup_rel_namespace_owner(&active_table_file_entry->node,
													&namespaceoid,
													&owneroid))
					{
						active_table_file_entry->ispushedback = true;
						break;
					}
				}

				active_table_entry = hash_search(local_active_table_stats_map, &active_table_file_entry->node,
				                                 HASH_ENTER, &found);
				active_table_entry->node = active_table_file_entry->node;
				active_table_entry->tablesize = diskquota_get_table_size_by_relfilenode(&active_table_entry->node);
				active_table_entry->namespace = namespaceoid;
				active_table_entry->owner = owneroid;
				active_table_entry->type = AT_EXTEND;
				hash_search(local_active_table_file_map, &active_table_file_entry->node, HASH_REMOVE, NULL);
				break;
			case TABLE_COMMIT_DELETE:
			case TABLE_IN_TRANSX_DELETE:
				active_table_entry = hash_search(local_active_table_stats_map, &active_table_file_entry->node,
				                                 HASH_ENTER, &found);
				active_table_entry->node = active_table_file_entry->node;
				active_table_entry->type = AT_UNLINK;
				hash_search(local_active_table_file_map, &active_table_file_entry->node, HASH_REMOVE, NULL);
				break;
			default:
				/* Unknown status of entry, ignore it*/
				ereport(LOG, (errmsg("found an entry in unexpected status, table status is %d, relnode is %d", active_table_file_entry->tablestatus,
					 active_table_file_entry->node.relNode)));
				hash_search(local_active_table_file_map, &active_table_file_entry->node, HASH_REMOVE, NULL);
				break;

		}
	}

	/* If table is not found, it could be in transaction, so push back to share memory */

	if (hash_get_num_entries(local_active_table_file_map) > 0)
	{
		bool  found;
		DiskQuotaActiveTableFileEntry *entry;

		/* traverse local active table map and rewrite them into share memory */
		hash_seq_init(&iter, local_active_table_file_map);
		LWLockAcquire(diskquota_locks.active_table_lock, LW_EXCLUSIVE);

		while ((active_table_file_entry = (DiskQuotaActiveTableFileEntry *) hash_seq_search(&iter)) != NULL)
		{
			entry = hash_search(active_tables_map, &active_table_file_entry->node, HASH_ENTER_NULL, &found);
			if (entry)
			{
				/* Keep unresolved events for the next worker cycle. */
				*entry = *active_table_file_entry;
			}
		}
		LWLockRelease(diskquota_locks.active_table_lock);
	}

	hash_destroy(local_active_table_file_map);
	return local_active_table_stats_map;
}

/**
 *  Hook function in smgr to report the active table
 *  information and stroe them in active table shared memory
 *  diskquota worker will consuming these active tables and
 *  recalculate their file size to update diskquota model.
 */
static void
report_active_table_SmgrStat(SMgrRelation reln, ActiveType at)
{
	report_active_table_relation_internal(&reln->smgr_rnode.node,
										  InvalidOid,
										  InvalidOid,
										  at);
}

static void
report_active_table_relation_internal(RelFileNode *node, Oid namespaceoid,
									  Oid owneroid, ActiveType at)
{
	DiskQuotaActiveTableFileEntry *entry = NULL;
	bool found = false;

	/* ignore the system table relfilenode */
	if (node->relNode < FirstNormalObjectId)
		return;

	LWLockAcquire(diskquota_locks.active_table_lock, LW_EXCLUSIVE);
	entry = hash_search(active_tables_map, node, HASH_ENTER_NULL, &found);
	if (entry && !entry->ispushedback)
	{
		entry->node = *node;

		/*
		 * A relation-aware caller already supplied transaction-local owner and
		 * namespace info for this relfilenode. Do not overwrite it with the
		 * generic smgr hook path, or the worker will stop seeing in-flight size
		 * changes for uncommitted relations.
		 */
		if (at != AT_UNLINK &&
			!OidIsValid(namespaceoid) &&
			(entry->tablestatus == TABLE_IN_TRANSX_CHANGE ||
			 entry->tablestatus == TABLE_IN_TRANSX_CREATE ||
			 entry->tablestatus == TABLE_IN_TRANSX_DELETE))
		{
			LWLockRelease(diskquota_locks.active_table_lock);
			return;
		}

		switch (at)
		{
			case AT_EXTEND :
			case AT_TRUNCATE :
				entry->tablestatus = OidIsValid(namespaceoid) ? TABLE_IN_TRANSX_CHANGE : TABLE_COMMIT_CHANGE;
				entry->inXnamespace = namespaceoid;
				entry->inXowner = owneroid;
				break;
			case AT_CREATE:
				entry->tablestatus = OidIsValid(namespaceoid) ? TABLE_IN_TRANSX_CREATE : TABLE_COMMIT_CREATE;
				entry->inXnamespace = namespaceoid;
				entry->inXowner = owneroid;
				break;
			case AT_UNLINK:
				entry->tablestatus = TABLE_COMMIT_DELETE;
				entry->inXnamespace = InvalidOid;
				entry->inXowner = InvalidOid; 
				break;
			default:
				entry->tablestatus = TABLE_UNKNOWN;
				break;
		}

	}
	/*
	 * if the entry is still in active list and marked as un-committed,
	 * this means the entry is only visible in transaction, and need to process here
	 * TODO: this is time consuming, may need to let user to choose enable or disable
	 */
	else if (entry && found && entry->ispushedback)
	{
		/* 
		 * If the entry status is TABLE_NOT_FOUND, but its action type is AT_UNLINK. This means
		 * the transaction is under committing or aborting, hence we just need ignore this active
		 * entry and send its unlink status back to worker.
		 */
		if (at == AT_UNLINK)
		{
			entry->tablestatus = TABLE_IN_TRANSX_DELETE;
			entry->inXnamespace = InvalidOid;
			entry->inXowner = InvalidOid;
		}
		else
		{
			/*
			 * The worker pushed this event back because the relation was not
			 * visible yet. Preserve the transaction-local owner/namespace
			 * supplied by relation-aware reporting instead of doing another
			 * catalog lookup while the relation may still be uncommitted.
			 */
			entry->inXnamespace = namespaceoid;
			entry->inXowner = owneroid;
			switch (at)
			{
			case AT_EXTEND :
			case AT_TRUNCATE :
				entry->tablestatus = TABLE_IN_TRANSX_CHANGE;
				break;
			case AT_CREATE:
				entry->tablestatus = TABLE_IN_TRANSX_CREATE;
				break;
			default:
				entry->tablestatus = TABLE_UNKNOWN;
				break;
			}
		}
	}
	else if (entry == NULL)
	{
		/* We may miss the file size change of this relation at current refresh interval.*/
		ereport(WARNING, (errmsg("Share memory is not enough for active tables.")));

	}
	LWLockRelease(diskquota_locks.active_table_lock);
}

/*
 * Resolve a relfilenode to pg_class.oid without SPI.
 *
 * We need to keep temporary relations visible here, because diskquota tracks
 * active table changes reported from storage hooks and those changes can come
 * from temporary tables as well.
 *
 * pg_class stores relations in the database default tablespace with
 * reltablespace = 0, while the storage hooks report the real tablespace OID in
 * RelFileNode. Search that representation first and then fall back to 0 when
 * the caller passes the database default tablespace.
 *
 * Note: for temporary relations, (reltablespace, relfilenode) is not a unique
 * identifier across backends. This function therefore returns the first catalog
 * match for that pair, which is sufficient for the current active-table path
 * but not a globally exact temp-table lookup.
 */
static Oid get_rel_oid(Oid reltablespace, Oid relfilenode)
{
	Oid reloid = InvalidOid;
	Relation relation;
	SysScanDesc scandesc;
	HeapTuple tuple;
	ScanKeyData skey[2];
	Oid scan_tablespace;
	int pass;

	relation = table_open(RelationRelationId, AccessShareLock);

	for (pass = 0; pass < 2; pass++)
	{
		scan_tablespace = reltablespace;

		/*
		 * pg_class stores 0 for relations in the database default tablespace.
		 * Search the represented tablespace first, then fall back to 0.
		 */
		if (pass == 1)
		{
			if (reltablespace != MyDatabaseTableSpace && reltablespace != InvalidOid)
				break;
			scan_tablespace = 0;
		}
		else if (scan_tablespace == MyDatabaseTableSpace)
		{
			scan_tablespace = 0;
		}

		ScanKeyInit(&skey[0],
					Anum_pg_class_reltablespace,
					BTEqualStrategyNumber,
					F_OIDEQ,
					ObjectIdGetDatum(scan_tablespace));
		ScanKeyInit(&skey[1],
					Anum_pg_class_relfilenode,
					BTEqualStrategyNumber,
					F_OIDEQ,
					ObjectIdGetDatum(relfilenode));

		scandesc = systable_beginscan(relation,
									  ClassTblspcRelfilenodeIndexId,
									  true,
									  NULL,
									  2,
									  skey);

		while (HeapTupleIsValid(tuple = systable_getnext(scandesc)))
		{
			Form_pg_class classform = (Form_pg_class) GETSTRUCT(tuple);

			if (classform->relpersistence == RELPERSISTENCE_TEMP)
			{
				/*
				 * Unlike RelidByRelfilenode(), do not skip temporary relations.
				 * diskquota needs to resolve them too when consuming active table
				 * entries recorded by the storage hooks.
				 */
				reloid = classform->oid;
				break;
			}

			if (!OidIsValid(reloid))
				reloid = classform->oid;
		}

		systable_endscan(scandesc);

		if (OidIsValid(reloid))
			break;
	}

	table_close(relation, AccessShareLock);

	return reloid;
}

/*
 * Look up namespace and owner for a relfilenode before the worker can account
 * for its active-table size entry.
 */
static bool
lookup_rel_namespace_owner(RelFileNode *node, Oid *namespaceoid, Oid *owneroid)
{
	Oid			relOid;
	HeapTuple	tuple;
	Form_pg_class rel;

	*namespaceoid = InvalidOid;
	*owneroid = InvalidOid;

	relOid = get_rel_oid(node->spcNode, node->relNode);
	if (!OidIsValid(relOid))
		return false;

	tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relOid));
	if (!HeapTupleIsValid(tuple))
		return false;

	rel = (Form_pg_class) GETSTRUCT(tuple);
	*namespaceoid = rel->relnamespace;
	*owneroid = rel->relowner;
	ReleaseSysCache(tuple);

	return true;
}
