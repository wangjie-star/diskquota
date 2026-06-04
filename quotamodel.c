/* -------------------------------------------------------------------------
 *
 * quotamodel.c
 *
 * This code is responsible for init disk quota model and refresh disk quota 
 * model.
 *
 * Copyright (C) 2013, PostgreSQL Global Development Group
 *
 *
 * -------------------------------------------------------------------------
 */
#include "postgres.h"
#include <dirent.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/reloptions.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/transam.h"
#include "access/xact.h"
#include "catalog/heap.h"
#include "catalog/namespace.h"
#include "catalog/pg_class.h"
#include "catalog/pg_database.h"
#include "catalog/pg_type.h"
#include "common/hashfn.h"
#include "commands/dbcommands.h"
#include "executor/spi.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "storage/fd.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/lsyscache.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/wait_event.h"

#include "activetable.h"
#include "diskquota.h"


/* cluster level max size of black list */
#define MAX_DISK_QUOTA_BLACK_ENTRIES (1024 * 1024)
/* cluster level init size of black list */
#define INIT_DISK_QUOTA_BLACK_ENTRIES 8192
/* per database level max size of black list */
#define MAX_LOCAL_DISK_QUOTA_BLACK_ENTRIES 8192
#define MIN_QUOTA_RESERVE_DIR "diskquota_min_reserve"
#if !(defined(HAVE_POSIX_FALLOCATE) && defined(__linux__))
/* Write reserve files in bounded chunks on platforms without fallocate. */
#define DISKQUOTA_RESERVE_WRITE_CHUNK_SIZE (1024 * 1024)
#endif

typedef struct TableSizeEntry TableSizeEntry;
typedef struct NamespaceSizeEntry NamespaceSizeEntry;
typedef struct RoleSizeEntry RoleSizeEntry;
typedef struct QuotaLimitEntry QuotaLimitEntry;
typedef struct BlackMapEntry BlackMapEntry;
typedef struct LocalBlackMapEntry LocalBlackMapEntry;

/* local cache of table disk size and corresponding schema and owner */
struct TableSizeEntry
{
	RelFileNode node;       /* hash table key */
	Oid			reloid;
	Oid			namespaceoid;
	Oid			owneroid;
	int64		totalsize;

};

/* local cache of namespace disk size */
struct NamespaceSizeEntry
{
	Oid			namespaceoid;
	int64		totalsize;
};

/* local cache of role disk size */
struct RoleSizeEntry
{
	Oid			owneroid;
	int64		totalsize;
};

/* local cache of disk quota limit */
struct QuotaLimitEntry
{
	Oid			targetoid;
	int64		limitsize;
	int64		minlimitsize;
};

/* global blacklist for which exceed their quota limit */
struct BlackMapEntry
{
	Oid			targetoid;
	Oid			databaseoid;
	uint32		targettype;
};

/* local blacklist for which exceed their quota limit */
struct LocalBlackMapEntry
{
	BlackMapEntry	keyitem;
	bool			isexceeded;
};

/* using hash table to support incremental update the table size entry.*/
static HTAB *table_size_map = NULL;
static HTAB *namespace_size_map = NULL;
static HTAB *role_size_map = NULL;
static HTAB *namespace_quota_limit_map = NULL;
static HTAB *role_quota_limit_map = NULL;

/* black list for database objects which exceed their quota limit */
static HTAB *disk_quota_black_map = NULL;
static HTAB *local_disk_quota_black_map = NULL;

/* Shared live quota state used by foreground writers for fast enforcement. */
HTAB *disk_quota_state_map = NULL;

static shmem_startup_hook_type prev_shmem_startup_hook = NULL;

/* functions to refresh disk quota model*/
static void refresh_disk_quota_usage(bool force);
static void calculate_table_disk_usage(bool force);
static void calculate_schema_disk_usage(void);
static void calculate_role_disk_usage(void);
static void flush_local_black_map(void);
static void check_disk_quota_by_oid(Oid targetOid, int64 current_usage, QuotaType type);
static void update_namespace_map(Oid namespaceoid, int64 updatesize);
static void update_role_map(Oid owneroid, int64 updatesize);
static void remove_namespace_map(Oid namespaceoid);
static void remove_role_map(Oid owneroid);
static bool namespace_has_quota(Oid namespaceoid);
static bool role_has_quota(Oid owneroid);
static bool should_track_relation(Oid namespaceoid, Oid owneroid);
static void sync_quota_state(Oid targetOid, int64 current_usage, QuotaType type);
static void cleanup_stale_quota_state_map(void);
static bool load_quotas(void);
static char *get_min_quota_reserve_dir(void);
#if !(defined(HAVE_POSIX_FALLOCATE) && defined(__linux__))
static int write_zeroes_to_reserve_file(File file, int64 target_bytes);
#endif
static bool min_quota_reserve_has_space(const char *dir, const char *path,
										int64 target_bytes);
static bool get_reserve_file_allocated_bytes(const char *path, int64 *allocated_bytes);
static void cap_min_quota_reserve_to_available_space(const char *dir,
													 QuotaType type,
													 Oid targetoid,
													 int64 *reserve_bytes);
static void adjust_min_quota_reserve_file(QuotaType type, Oid targetoid,
										  int64 target_bytes,
										  bool check_free_space);
static void truncate_all_min_quota_files(void);

static Size DiskQuotaShmemSize(void);
static void disk_quota_shmem_startup(void);

/*
 * DiskQuotaShmemSize
 * Compute space needed for diskquota-related shared memory
 */
Size
DiskQuotaShmemSize(void)
{
	Size		size;

	size = sizeof(MessageBox);
	size = add_size(size, hash_estimate_size(MAX_DISK_QUOTA_BLACK_ENTRIES, sizeof(BlackMapEntry)));
	/* Reserve shared memory for live usage and reservation accounting. */
	size = add_size(size, hash_estimate_size(MAX_DISK_QUOTA_BLACK_ENTRIES, sizeof(DiskQuotaStateEntry)));
	size = add_size(size, hash_estimate_size(diskquota_max_active_tables, sizeof(DiskQuotaActiveTableEntry)));
	return size;
}

/*
 * Attach diskquota's global lock pointers to the named LWLock tranche.
 */
static void
init_lwlocks(void)
{
	LWLockPadded *base;

	/* Map the named tranche slots to the locks used by diskquota. */
	base = GetNamedLWLockTranche("diskquota_locks");
	diskquota_locks.active_table_lock = &base[0].lock;
	diskquota_locks.black_map_lock = &base[1].lock;
	diskquota_locks.message_box_lock = &base[2].lock;
	diskquota_locks.quota_state_lock = &base[3].lock;
}
/*
 * DiskQuotaShmemInit
 *		Allocate and initialize diskquota-related shared memory
 */
void
disk_quota_shmem_startup(void)
{
	bool		found;
	HASHCTL		hash_ctl;

	if (prev_shmem_startup_hook)
		(*prev_shmem_startup_hook)();

	disk_quota_black_map = NULL;

	/* Shared memory maps and locks must be initialized under this lock. */
	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);

	init_lwlocks();
	message_box = ShmemInitStruct("disk_quota_message_box",
								sizeof(MessageBox),
								&found);
	if (!found)
		memset((void*)message_box, 0, sizeof(MessageBox));

	memset(&hash_ctl, 0, sizeof(hash_ctl));
	hash_ctl.keysize = sizeof(BlackMapEntry);
	hash_ctl.entrysize = sizeof(BlackMapEntry);
	hash_ctl.hash = tag_hash;

	disk_quota_black_map = ShmemInitHash("blackmap whose quota limitation is reached",
									INIT_DISK_QUOTA_BLACK_ENTRIES,
									MAX_DISK_QUOTA_BLACK_ENTRIES,
									&hash_ctl,
									HASH_ELEM | HASH_FUNCTION);

	memset(&hash_ctl, 0, sizeof(hash_ctl));
	hash_ctl.keysize = sizeof(DiskQuotaStateKey);
	hash_ctl.entrysize = sizeof(DiskQuotaStateEntry);
	hash_ctl.hash = tag_hash;
	disk_quota_state_map = ShmemInitHash("diskquota shared quota state",
									INIT_DISK_QUOTA_BLACK_ENTRIES,
									MAX_DISK_QUOTA_BLACK_ENTRIES,
									&hash_ctl,
									HASH_ELEM | HASH_FUNCTION);

	init_shm_worker_active_tables();

	LWLockRelease(AddinShmemInitLock);
}

void
init_disk_quota_shmem(void)
{
	/*
	 * Request additional shared resources.  (These are no-ops if we're not in
	 * the postmaster process.)  We'll allocate or attach to the shared
	 * resources in pgss_shmem_startup().
	 */
	RequestAddinShmemSpace(DiskQuotaShmemSize());
	RequestNamedLWLockTranche("diskquota_locks", 4);

	/*
	 * Install startup hook to initialize our shared memory.
	 */
	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = disk_quota_shmem_startup;
}

/*
 * Init disk quota model when the worker process firstly started.
 */
void
init_disk_quota_model(void)
{
	HASHCTL		hash_ctl;

	/* init hash table for table/schema/role etc.*/
	memset(&hash_ctl, 0, sizeof(hash_ctl));
	hash_ctl.keysize = sizeof(RelFileNode);
	hash_ctl.entrysize = sizeof(TableSizeEntry);
	hash_ctl.hcxt = CurrentMemoryContext;
	hash_ctl.hash = tag_hash;

	table_size_map = hash_create("TableSizeEntry map",
								1024 * 8,
								&hash_ctl,
								HASH_ELEM | HASH_CONTEXT | HASH_FUNCTION);

	memset(&hash_ctl, 0, sizeof(hash_ctl));
	hash_ctl.keysize = sizeof(Oid);
	hash_ctl.entrysize = sizeof(NamespaceSizeEntry);
	hash_ctl.hcxt = CurrentMemoryContext;
	hash_ctl.hash = oid_hash;

	namespace_size_map = hash_create("NamespaceSizeEntry map",
								1024,
								&hash_ctl,
								HASH_ELEM | HASH_CONTEXT | HASH_FUNCTION);

	memset(&hash_ctl, 0, sizeof(hash_ctl));
	hash_ctl.keysize = sizeof(Oid);
	hash_ctl.entrysize = sizeof(RoleSizeEntry);
	hash_ctl.hcxt = CurrentMemoryContext;
	hash_ctl.hash = oid_hash;

	role_size_map = hash_create("RoleSizeEntry map",
								1024,
								&hash_ctl,
								HASH_ELEM | HASH_CONTEXT | HASH_FUNCTION);

	memset(&hash_ctl, 0, sizeof(hash_ctl));
	hash_ctl.keysize = sizeof(Oid);
	hash_ctl.entrysize = sizeof(QuotaLimitEntry);
	hash_ctl.hcxt = CurrentMemoryContext;
	hash_ctl.hash = oid_hash;

	namespace_quota_limit_map = hash_create("Namespace QuotaLimitEntry map",
								1024,
								&hash_ctl,
								HASH_ELEM | HASH_CONTEXT | HASH_FUNCTION);

	role_quota_limit_map = hash_create("Role QuotaLimitEntry map",
								1024,
								&hash_ctl,
								HASH_ELEM | HASH_CONTEXT | HASH_FUNCTION);

	memset(&hash_ctl, 0, sizeof(hash_ctl));
	hash_ctl.keysize = sizeof(BlackMapEntry);
	hash_ctl.entrysize = sizeof(LocalBlackMapEntry);
	hash_ctl.hcxt = CurrentMemoryContext;
	hash_ctl.hash = tag_hash;

	local_disk_quota_black_map = hash_create("local blackmap whose quota limitation is reached",
									MAX_LOCAL_DISK_QUOTA_BLACK_ENTRIES,
									&hash_ctl,
									HASH_ELEM | HASH_CONTEXT | HASH_FUNCTION);
}

/*
 * diskquota worker will refresh disk quota model
 * periodically. It will reload quota setting and 
 * recalculate the changed disk usage.
 */
void
refresh_disk_quota_model(bool force)
{
	elog(DEBUG1,"check disk quota begin");
	StartTransactionCommand();
	SPI_connect();
	PushActiveSnapshot(GetTransactionSnapshot());
	/* skip refresh model when load_quotas failed */
	if (load_quotas())
	{
		refresh_disk_quota_usage(force);
	}
	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();
	elog(DEBUG1,"check disk quota end");
}

/*
 * Update the disk usage of nameapsce and role.
 * Put the exceeded namespace and role into shared black map.
 */
static void
refresh_disk_quota_usage(bool force)
{
	/* recalculate the disk usage of table, schema and role */
	calculate_table_disk_usage(force);
	calculate_schema_disk_usage();
	calculate_role_disk_usage();
	/* Drop shared enforcement state after quota rows disappear. */
	cleanup_stale_quota_state_map();
	reconcile_min_quota_reserve_files();
	/* copy local black map back to shared black map */
	flush_local_black_map();
}

/*
 * Generate the new shared blacklist from the local_black_list which
 * exceed the quota limit.
 * local_balck_list is used to reduce the lock race.
 */
static void
flush_local_black_map(void)
{
	HASH_SEQ_STATUS iter;
	LocalBlackMapEntry* localblackentry;
	BlackMapEntry* blackentry;
	bool found;

	LWLockAcquire(diskquota_locks.black_map_lock, LW_EXCLUSIVE);

	hash_seq_init(&iter, local_disk_quota_black_map);
	while ((localblackentry = hash_seq_search(&iter)) != NULL)
	{
		if (localblackentry->isexceeded)
		{
			blackentry = (BlackMapEntry*) hash_search(disk_quota_black_map,
							   (void *) &localblackentry->keyitem,
							   HASH_ENTER_NULL, &found);
			if (blackentry == NULL)
			{
				elog(WARNING, "shared disk quota black map size limit reached.");
			}
			else
			{
				/* new db objects which exceed quota limit */
				if (!found)
				{
					blackentry->targetoid = localblackentry->keyitem.targetoid;
					blackentry->databaseoid = MyDatabaseId;
					blackentry->targettype = localblackentry->keyitem.targettype;
				}
			}
			localblackentry->isexceeded = false;
		}
		else
		{
			/* db objects are removed or under quota limit in the new loop */
			(void) hash_search(disk_quota_black_map,
							   (void *) &localblackentry->keyitem,
							   HASH_REMOVE, NULL);
			(void) hash_search(local_disk_quota_black_map,
							   (void *) &localblackentry->keyitem,
							   HASH_REMOVE, NULL);
		}
	}
	LWLockRelease(diskquota_locks.black_map_lock);
}

/*
 * Compare the disk quota limit and current usage of a database object.
 * Put them into local blacklist if quota limit is exceeded.
 */
static void check_disk_quota_by_oid(Oid targetOid, int64 current_usage, QuotaType type)
{
	bool					found;
	int32 					quota_limit_mb;
	int32 					current_usage_mb;
	LocalBlackMapEntry*		localblackentry;
	BlackMapEntry 			keyitem;

	QuotaLimitEntry* quota_entry;
	if (type == NAMESPACE_QUOTA)
	{
		quota_entry = (QuotaLimitEntry *)hash_search(namespace_quota_limit_map,
											&targetOid,
											HASH_FIND, &found);
	}
	else if (type == ROLE_QUOTA)
	{
		quota_entry = (QuotaLimitEntry *)hash_search(role_quota_limit_map,
											&targetOid,
											HASH_FIND, &found);
	}
	else
	{
		/* skip check if not namespace or role quota*/
		return;
	}

	if (!found)
	{
		/* default no limit */
		return;
	}

	/*
	 * Min quota-only entries are kept in the quota maps so reserve files can
	 * be reconciled, but they must not participate in quota enforcement.
	 */
	if (quota_entry->limitsize <= 0)
	{
		memset(&keyitem, 0, sizeof(BlackMapEntry));
		keyitem.targetoid = targetOid;
		keyitem.databaseoid = MyDatabaseId;
		keyitem.targettype = (uint32)type;
		localblackentry = (LocalBlackMapEntry*) hash_search(local_disk_quota_black_map,
					&keyitem,
					HASH_ENTER, &found);
		localblackentry->isexceeded = false;
		return;
	}

	sync_quota_state(targetOid, current_usage, type);
	quota_limit_mb = quota_entry->limitsize;
	current_usage_mb = current_usage / (1024 *1024);
	if(current_usage_mb >= quota_limit_mb)
	{
		memset(&keyitem, 0, sizeof(BlackMapEntry));
		keyitem.targetoid = targetOid;
		keyitem.databaseoid = MyDatabaseId;
		keyitem.targettype = (uint32)type;
		elog(DEBUG1,"Put object %u to blacklist with quota limit:%d, current usage:%d",
				targetOid, quota_limit_mb, current_usage_mb);
		localblackentry = (LocalBlackMapEntry*) hash_search(local_disk_quota_black_map,
					&keyitem,
					HASH_ENTER, &found);
		localblackentry->isexceeded = true;
	}
	else
	{
		memset(&keyitem, 0, sizeof(BlackMapEntry));
		keyitem.targetoid = targetOid;
		keyitem.databaseoid = MyDatabaseId;
		keyitem.targettype = (uint32)type;
		localblackentry = (LocalBlackMapEntry*) hash_search(local_disk_quota_black_map,
					&keyitem,
					HASH_ENTER, &found);
		localblackentry->isexceeded = false;
	}

}

/*
 *  Remove a namespace from local namespace_size_map
 */
static void
remove_namespace_map(Oid namespaceoid)
{
	hash_search(namespace_size_map,
			&namespaceoid,
			HASH_REMOVE, NULL);
}

/*
 * Update the current disk usage of a namespace in namespace_size_map.
 */
static void
update_namespace_map(Oid namespaceoid, int64 updatesize)
{
	bool found;
	NamespaceSizeEntry* nsentry;
	nsentry = (NamespaceSizeEntry *)hash_search(namespace_size_map,
			&namespaceoid,
			HASH_ENTER, &found);
	if (!found)
	{
		nsentry->namespaceoid = namespaceoid;
		nsentry->totalsize = updatesize;
	}
	else {
		nsentry->totalsize += updatesize;
	}

}

/*
 *  Remove a namespace from local role_size_map
 */
static void
remove_role_map(Oid owneroid)
{
	hash_search(role_size_map,
			&owneroid,
			HASH_REMOVE, NULL);
}

/*
 * Return whether a namespace has any configured quota entry.
 */
static bool
namespace_has_quota(Oid namespaceoid)
{
	bool found;

	/* A namespace is tracked only when a limit or min quota is configured. */
	hash_search(namespace_quota_limit_map, &namespaceoid, HASH_FIND, &found);
	return found;
}

/*
 * Return whether a role has any configured quota entry.
 */
static bool
role_has_quota(Oid owneroid)
{
	bool found;

	hash_search(role_quota_limit_map, &owneroid, HASH_FIND, &found);
	return found;
}

/*
 * Decide whether a relation should stay in the worker's size cache.
 */
static bool
should_track_relation(Oid namespaceoid, Oid owneroid)
{
	return namespace_has_quota(namespaceoid) || role_has_quota(owneroid);
}

/*
 * Synchronize the shared quota state for one quota target.
 *
 * Writers consult this state for fast enforcement, while the worker refreshes
 * used_bytes from its model to keep it close to reality.
 */
static void
sync_quota_state(Oid targetOid, int64 current_usage, QuotaType type)
{
	bool found;
	DiskQuotaStateKey keyitem;
	DiskQuotaStateEntry *entry;
	QuotaLimitEntry *quota_entry;

	if (type == NAMESPACE_QUOTA)
		quota_entry = (QuotaLimitEntry *) hash_search(namespace_quota_limit_map,
													  &targetOid,
													  HASH_FIND,
													  &found);
	else
		quota_entry = (QuotaLimitEntry *) hash_search(role_quota_limit_map,
													  &targetOid,
													  HASH_FIND,
													  &found);
	if (!found)
		return;

	/* The shared state key is scoped by database and quota target type. */
	memset(&keyitem, 0, sizeof(keyitem));
	keyitem.targetoid = targetOid;
	keyitem.databaseoid = MyDatabaseId;
	keyitem.targettype = (uint32) type;

	LWLockAcquire(diskquota_locks.quota_state_lock, LW_EXCLUSIVE);
	entry = (DiskQuotaStateEntry *) hash_search(disk_quota_state_map,
												&keyitem,
												HASH_ENTER_NULL,
												&found);
	if (entry)
	{
		if (!found)
		{
			entry->key = keyitem;
			entry->reserved_bytes = 0;
		}
		entry->limit_bytes = quota_entry->limitsize * 1024 * 1024;
		entry->used_bytes = current_usage;
		if (type == NAMESPACE_QUOTA)
		{
			char *nspname = get_namespace_name(targetOid);

			if (nspname != NULL)
				strlcpy(entry->targetname, nspname, NAMEDATALEN);
			else
				entry->targetname[0] = '\0';
		}
		else
		{
			char *rolname = GetUserNameFromId(targetOid, false);

			strlcpy(entry->targetname, rolname, NAMEDATALEN);
		}
	}
	else
	{
		elog(WARNING, "shared disk quota state map size limit reached.");
	}
	LWLockRelease(diskquota_locks.quota_state_lock);
}

/*
 * Remove shared quota-state entries whose configuration was deleted.
 *
 * Entries with outstanding reservations are kept until writers release them.
 */
static void
cleanup_stale_quota_state_map(void)
{
	HASH_SEQ_STATUS iter;
	DiskQuotaStateEntry *entry;

	LWLockAcquire(diskquota_locks.quota_state_lock, LW_EXCLUSIVE);
	hash_seq_init(&iter, disk_quota_state_map);
	while ((entry = hash_seq_search(&iter)) != NULL)
	{
		bool keep_entry = true;

		if (entry->key.databaseoid != MyDatabaseId)
			continue;

		/* Keep configured targets; stale unreserved entries can be removed. */
		if (entry->key.targettype == NAMESPACE_QUOTA)
			keep_entry = namespace_has_quota(entry->key.targetoid);
		else if (entry->key.targettype == ROLE_QUOTA)
			keep_entry = role_has_quota(entry->key.targetoid);

		if (!keep_entry && entry->reserved_bytes == 0)
			hash_search(disk_quota_state_map, &entry->key, HASH_REMOVE, NULL);
	}
	LWLockRelease(diskquota_locks.quota_state_lock);
}

/*
 * Update the current disk usage of a namespace in role_size_map.
 */
static void
update_role_map(Oid owneroid, int64 updatesize)
{
	bool found;
	RoleSizeEntry* rolentry;
	rolentry = (RoleSizeEntry *)hash_search(role_size_map,
			&owneroid,
			HASH_ENTER, &found);
	if (!found)
	{
		rolentry->owneroid = owneroid;
		rolentry->totalsize = updatesize;
	}
	else {
		rolentry->totalsize += updatesize;
	}

}

/*
 *  Incremental way to update the disk quota of every database objects
 *  Recalculate the table's disk usage when it's a new table or active table.
 *  Detect the removed table if it's nolonger in pg_class.
 *  If change happens, no matter size change or owner change,
 *  update namespace_size_map and role_size_map correspondingly.
 *  Parameter 'force' set to true at initialization stage to recalculate 
 *  the file size of all the tables.
 *
 */
static void
calculate_table_disk_usage(bool force)
{
	bool found;
	bool active_tbl_found = false;
	Relation	classRel;
	HeapTuple	tuple;
	TableScanDesc relScan;
	RelFileNode node;
	TableSizeEntry *tsentry = NULL;
	Oid			relOid;
	HASH_SEQ_STATUS iter;
	HTAB *local_active_table_stat_map;
	DiskQuotaActiveTableEntry *active_table_entry;

	classRel = table_open(RelationRelationId, AccessShareLock);
	relScan = table_beginscan_catalog(classRel, 0, NULL);

	/* TODO: init process could be separated to speed up processing */
	local_active_table_stat_map = pg_fetch_active_tables(force);

	/*
	 * scan pg_class to detect table event: drop, reset schema, reset owenr.
	 * calculate the file size for active table and update namespace_size_map
	 * and role_size_map
	 */
	while ((tuple = heap_getnext(relScan, ForwardScanDirection)) != NULL)
	{
		Form_pg_class classForm = (Form_pg_class) GETSTRUCT(tuple);
		bool track_relation;
		found = false;

		if (classForm->relkind != RELKIND_RELATION &&
			classForm->relkind != RELKIND_MATVIEW)
			continue;
		relOid = classForm->oid;

		/* ignore system table*/
		if(relOid < FirstNormalObjectId)
			continue;

		node.dbNode = MyDatabaseId;
		if (classForm->reltablespace == 0)
		{
			/* 
			 * relfilenode table space could not be zero, so using MyDatabaseTableSpace to record the correct
			 * default table space oid
			 */
			node.spcNode = MyDatabaseTableSpace;
		}
		else
		{
			node.spcNode = classForm->reltablespace;
		}
		node.relNode = classForm->relfilenode;
		track_relation = should_track_relation(classForm->relnamespace,
											  classForm->relowner);

		if (!track_relation)
		{
			tsentry = (TableSizeEntry *) hash_search(table_size_map,
												 &node,
												 HASH_FIND,
												 &found);
			if (found)
			{
				update_namespace_map(tsentry->namespaceoid, -1 * tsentry->totalsize);
				update_role_map(tsentry->owneroid, -1 * tsentry->totalsize);
				hash_search(table_size_map, &node, HASH_REMOVE, NULL);
			}
			continue;
		}

		tsentry = (TableSizeEntry *)hash_search(table_size_map,
		                                        &node,
		                                        HASH_ENTER, &found);


		/* We need to check whether such table is in local cache yet. If not, we init the entry firstly. */
		if(!found)
		{
			tsentry->node = node;
			tsentry->reloid = relOid;
			tsentry->namespaceoid = classForm->relnamespace;
			tsentry->owneroid = classForm->relowner;
			tsentry->totalsize = 0;

		}

		/* The worker is single thread, so it should be safe when using HASH_REMOVE as there is no other thread
		 * on this hash table
		 * */
		active_table_entry = (DiskQuotaActiveTableEntry *) hash_search(local_active_table_stat_map, &node, HASH_REMOVE, &active_tbl_found);

		/* skip to recalculate the tables which are not in active list and not at initializatio stage*/
		if(active_tbl_found)
		{
			int64 oldtotalsize;

			if (active_table_entry->type == AT_UNLINK)
			{
				/* in case of the relate file has been removed, but the relfilenode is still existing in catalog */
				update_namespace_map(tsentry->namespaceoid, -1 * tsentry->totalsize);
				update_role_map(tsentry->owneroid, -1 * tsentry->totalsize);
				hash_search(table_size_map, &node, HASH_REMOVE, NULL);
			}
			else
			{
				oldtotalsize = tsentry->totalsize;
				tsentry->totalsize = active_table_entry->tablesize;
				update_namespace_map(tsentry->namespaceoid, tsentry->totalsize - oldtotalsize);
				update_role_map(tsentry->owneroid, tsentry->totalsize - oldtotalsize);
			}
		}

		/* if schema change, transfer the file size */
		if (tsentry->namespaceoid != classForm->relnamespace)
		{
			update_namespace_map(tsentry->namespaceoid, -1 * tsentry->totalsize);
			tsentry->namespaceoid = classForm->relnamespace;
			update_namespace_map(tsentry->namespaceoid, tsentry->totalsize);
		}
		/* if owner change, transfer the file size */
		if(tsentry->owneroid != classForm->relowner)
		{
			update_role_map(tsentry->owneroid, -1 * tsentry->totalsize);
			tsentry->owneroid = classForm->relowner;
			update_role_map(tsentry->owneroid, tsentry->totalsize);
		}
	}

	table_endscan(relScan);
	table_close(classRel, AccessShareLock);

	/* process table objects that are not (visible) in catalog yet */
	hash_seq_init(&iter, local_active_table_stat_map);
	while ((active_table_entry = (DiskQuotaActiveTableEntry *) hash_seq_search(&iter)) != NULL)
	{

		tsentry = (TableSizeEntry *)hash_search(table_size_map,
		                                        &active_table_entry->node,
		                                        HASH_ENTER, &found);



		/* A new invisible table object found, we need to init it firstly and then do update */
		if(!found && active_table_entry->type != AT_UNLINK)
		{
			/*
			 * In-transaction relfilenodes may not have pg_class rows visible
			 * yet, so use the namespace/owner captured by active-table
			 * relation-aware reporting.
			 */
			if (!should_track_relation(active_table_entry->namespace,
									   active_table_entry->owner))
				continue;

			tsentry->node = active_table_entry->node;
			tsentry->reloid = InvalidOid;
			tsentry->namespaceoid = active_table_entry->namespace;
			tsentry->owneroid = active_table_entry->owner;
			tsentry->totalsize = active_table_entry->tablesize;

			update_namespace_map(tsentry->namespaceoid, tsentry->totalsize);
			update_role_map(tsentry->owneroid, tsentry->totalsize);

			ereport(DEBUG1, (errmsg("An active relfilenode %d:%d is added into local cache",
			                       active_table_entry->node.relNode, active_table_entry->node.spcNode)));

		}
		else if (found && active_table_entry->type != AT_UNLINK)
		{
			int64 oldtotalsize;

			if (!should_track_relation(tsentry->namespaceoid, tsentry->owneroid))
			{
				update_role_map(tsentry->owneroid, -1 * tsentry->totalsize);
				update_namespace_map(tsentry->namespaceoid, -1 * tsentry->totalsize);
				hash_search(table_size_map, &active_table_entry->node, HASH_REMOVE, NULL);
				continue;
			}

			oldtotalsize = tsentry->totalsize;
			tsentry->totalsize = active_table_entry->tablesize;
			update_namespace_map(tsentry->namespaceoid, tsentry->totalsize - oldtotalsize);
			update_role_map(tsentry->owneroid, tsentry->totalsize - oldtotalsize);
			ereport(DEBUG1, (errmsg("An active relfilenode %d:%d is updated into local cache",
			                     active_table_entry->node.relNode, active_table_entry->node.spcNode)));
		}
		else if (found && active_table_entry->type == AT_UNLINK)
		{
			update_role_map(tsentry->owneroid, -1 * tsentry->totalsize);
			update_namespace_map(tsentry->namespaceoid, -1 * tsentry->totalsize);
			hash_search(table_size_map, &active_table_entry->node, HASH_REMOVE, NULL);
			ereport(DEBUG1, (errmsg("An active relfilenode %d:%d is deleted into local cache",
			                     active_table_entry->node.relNode, active_table_entry->node.spcNode)));
		}
		else if (!found && active_table_entry->type == AT_UNLINK)
		{
			/* This case means the table has been created, the dropped out in one cycle of diskquota worker process */
			continue;
		}
		else
		{
			ereport(ERROR, (errmsg("An active relfilenode %d:%d is under incorrect status",
			                     active_table_entry->node.relNode, active_table_entry->node.spcNode)));

		}

	}
	hash_destroy(local_active_table_stat_map);
}

/*
 * Check the namespace quota limit and current usage
 * Remove dropped namespace from namespace_size_map
 */
static void calculate_schema_disk_usage(void)
{
	HeapTuple	tuple;
	HASH_SEQ_STATUS iter;
	NamespaceSizeEntry* nsentry;
	QuotaLimitEntry *quota_entry;
	Oid namespaceoid;
	bool found;
	hash_seq_init(&iter, namespace_size_map);

	while ((nsentry = hash_seq_search(&iter)) != NULL)
	{
		/* check if namespace is already be deleted */
		tuple = SearchSysCache1(NAMESPACEOID, ObjectIdGetDatum(nsentry->namespaceoid));
		if (!HeapTupleIsValid(tuple))
		{
			remove_namespace_map(nsentry->namespaceoid);
			continue;
		}
			ReleaseSysCache(tuple);
			check_disk_quota_by_oid(nsentry->namespaceoid, nsentry->totalsize, NAMESPACE_QUOTA);
	}

	hash_seq_init(&iter, namespace_quota_limit_map);
	while ((quota_entry = hash_seq_search(&iter)) != NULL)
	{
		namespaceoid = quota_entry->targetoid;
		nsentry = (NamespaceSizeEntry *) hash_search(namespace_size_map,
													 &namespaceoid,
													 HASH_FIND,
													 &found);
		/* A configured namespace with no tracked relations still has usage 0. */
		if (!found)
			check_disk_quota_by_oid(namespaceoid, 0, NAMESPACE_QUOTA);
	}
}

/*
 * Check the role quota limit and current usage
 * Remove dropped role from roel_size_map
 */
static void calculate_role_disk_usage(void)
{
	HeapTuple	tuple;
	HASH_SEQ_STATUS iter;
	RoleSizeEntry* rolentry;
	QuotaLimitEntry *quota_entry;
	Oid owneroid;
	bool found;
	hash_seq_init(&iter, role_size_map);

	while ((rolentry = hash_seq_search(&iter)) != NULL)
	{
		/* check if role is already be deleted */
		tuple = SearchSysCache1(AUTHOID, ObjectIdGetDatum(rolentry->owneroid));
		if (!HeapTupleIsValid(tuple))
		{
			remove_role_map(rolentry->owneroid);
			continue;
		}
			ReleaseSysCache(tuple);
			check_disk_quota_by_oid(rolentry->owneroid, rolentry->totalsize, ROLE_QUOTA);
	}

	hash_seq_init(&iter, role_quota_limit_map);
	while ((quota_entry = hash_seq_search(&iter)) != NULL)
	{
		owneroid = quota_entry->targetoid;
		rolentry = (RoleSizeEntry *) hash_search(role_size_map,
												 &owneroid,
												 HASH_FIND,
												 &found);
		/* A configured role with no tracked relations still has usage 0. */
		if (!found)
			check_disk_quota_by_oid(owneroid, 0, ROLE_QUOTA);
	}
}

/*
 * Load quotas from diskquota configuration table(quota_config).
*/
static bool
load_quotas(void)
{
	int			ret;
	TupleDesc	tupdesc;
	int			i;
	bool		found;
	QuotaLimitEntry* quota_entry;
	HASH_SEQ_STATUS iter;

	RangeVar   *rv;
	Relation	rel;

	rv = makeRangeVar("diskquota", "quota_config", -1);
	rel = table_openrv_extended(rv, AccessShareLock, true);
	if (!RelationIsValid(rel))
	{
		/* configuration table is missing. */
		elog(LOG, "configuration table \"quota_config\" is missing in database \"%s\"," 
				" please recreate diskquota extension",
			 get_database_name(MyDatabaseId));
		return false;
	}
	table_close(rel, NoLock);

	/* clear entries in quota limit map*/
	hash_seq_init(&iter, namespace_quota_limit_map);
	while ((quota_entry = hash_seq_search(&iter)) != NULL)
	{
		(void) hash_search(namespace_quota_limit_map,
				(void *) &quota_entry->targetoid,
				HASH_REMOVE, NULL);
	}

	hash_seq_init(&iter, role_quota_limit_map);
	while ((quota_entry = hash_seq_search(&iter)) != NULL)
	{
		(void) hash_search(role_quota_limit_map,
				(void *) &quota_entry->targetoid,
				HASH_REMOVE, NULL);
	}

	ret = SPI_execute("select targetoid, quotatype, quotalimitMB, minlimitMB from diskquota.quota_config", true, 0);
	if (ret != SPI_OK_SELECT)
		elog(FATAL, "SPI_execute failed: error code %d", ret);

	tupdesc = SPI_tuptable->tupdesc;
	if (tupdesc->natts != 4 ||
		TupleDescAttr(tupdesc, 0)->atttypid != OIDOID ||
		TupleDescAttr(tupdesc, 1)->atttypid != INT4OID ||
		TupleDescAttr(tupdesc, 2)->atttypid != INT8OID ||
		TupleDescAttr(tupdesc, 3)->atttypid != INT8OID)
	{
		elog(LOG, "configuration table \"quota_config\" is corruptted in database \"%s\"," 
				" please recreate diskquota extension",
			 get_database_name(MyDatabaseId));
		return false;
	}

	for (i = 0; i < SPI_processed; i++)
	{
		HeapTuple	tup = SPI_tuptable->vals[i];
		Datum		dat;
		Oid			targetOid;
		int64		quota_limit_mb;
		int64		min_limit_mb = -1;
		QuotaType	quotatype;
		bool		isnull;

		dat = SPI_getbinval(tup, tupdesc, 1, &isnull);
		if (isnull)
			continue;
		targetOid = DatumGetObjectId(dat);
		
		dat = SPI_getbinval(tup, tupdesc, 2, &isnull);
		if (isnull)
			continue;
		quotatype = (QuotaType)DatumGetInt32(dat);

		dat = SPI_getbinval(tup, tupdesc, 3, &isnull);
		if (isnull)
			continue;
		quota_limit_mb = DatumGetInt64(dat);
		dat = SPI_getbinval(tup, tupdesc, 4, &isnull);
		if (!isnull)
			min_limit_mb = DatumGetInt64(dat);

		if (quotatype == NAMESPACE_QUOTA)
		{
			quota_entry = (QuotaLimitEntry *)hash_search(namespace_quota_limit_map,
												&targetOid,
												HASH_ENTER, &found);
			quota_entry->limitsize = quota_limit_mb;
			quota_entry->minlimitsize = min_limit_mb;
		}
		else if (quotatype == ROLE_QUOTA)
		{
			quota_entry = (QuotaLimitEntry *)hash_search(role_quota_limit_map,
												&targetOid,
												HASH_ENTER, &found);
			quota_entry->limitsize = quota_limit_mb;
			quota_entry->minlimitsize = min_limit_mb;
		}
	}
	return true;
}

/*
 * Given table oid, search for namespace and owner.
 */
static void
get_rel_owner_schema(Oid relid, Oid *ownerOid, Oid *nsOid)
{
	HeapTuple	tp;

	tp = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
	if (HeapTupleIsValid(tp))
	{
		Form_pg_class reltup = (Form_pg_class) GETSTRUCT(tp);
		*ownerOid = reltup->relowner;
		*nsOid = reltup->relnamespace;
		ReleaseSysCache(tp);
	}
	return;
}

/*
 * Given table oid, check whether quota limit
 * of table's schema or table's owner are reached.
 * Do enforcemet if quota exceeds.
 */
bool
quota_check_common(Oid reloid)
{
	Oid ownerOid = InvalidOid;
	Oid nsOid = InvalidOid;
	const char *nsName = NULL;
	const char *ownerName = NULL;

	get_rel_owner_schema(reloid, &ownerOid, &nsOid);

	if (OidIsValid(nsOid))
		nsName = get_namespace_name(nsOid);
	if (OidIsValid(ownerOid))
		ownerName = GetUserNameFromId(ownerOid, false);

	return quota_check_common_relation(nsOid, nsName, ownerOid, ownerName);
}

bool
quota_check_common_relation(Oid nsOid, const char *nsName,
							Oid ownerOid, const char *ownerName)
{
	BlackMapEntry keyitem;
	bool ns_blacklisted = false;
	bool role_blacklisted = false;
	bool ns_state_exceeded = false;
	bool role_state_exceeded = false;

	memset(&keyitem, 0, sizeof(BlackMapEntry));
	LWLockAcquire(diskquota_locks.black_map_lock, LW_SHARED);

	/* First check the worker-maintained blacklist for schema and role. */
	if (nsOid != InvalidOid)
	{
		keyitem.targetoid = nsOid;
		keyitem.databaseoid = MyDatabaseId;
		keyitem.targettype = NAMESPACE_QUOTA;
		hash_search(disk_quota_black_map, &keyitem, HASH_FIND, &ns_blacklisted);
	}

	if (ownerOid != InvalidOid)
	{
		keyitem.targetoid = ownerOid;
		keyitem.databaseoid = MyDatabaseId;
		keyitem.targettype = ROLE_QUOTA;
		hash_search(disk_quota_black_map, &keyitem, HASH_FIND, &role_blacklisted);
	}
	LWLockRelease(diskquota_locks.black_map_lock);

	/* Then check shared quota state, which can be fresher than the blacklist. */
	if (nsOid != InvalidOid)
	{
		DiskQuotaStateKey statekey;
		DiskQuotaStateEntry *state;
		bool found;

		memset(&statekey, 0, sizeof(DiskQuotaStateKey));
		statekey.targetoid = nsOid;
		statekey.databaseoid = MyDatabaseId;
		statekey.targettype = NAMESPACE_QUOTA;

		LWLockAcquire(diskquota_locks.quota_state_lock, LW_SHARED);
		state = (DiskQuotaStateEntry *) hash_search(disk_quota_state_map,
													&statekey,
													HASH_FIND,
													&found);
		if (found && state->used_bytes >= state->limit_bytes)
			ns_state_exceeded = true;
		LWLockRelease(diskquota_locks.quota_state_lock);
	}

	if (ownerOid != InvalidOid)
	{
		DiskQuotaStateKey statekey;
		DiskQuotaStateEntry *state;
		bool found;

		memset(&statekey, 0, sizeof(DiskQuotaStateKey));
		statekey.targetoid = ownerOid;
		statekey.databaseoid = MyDatabaseId;
		statekey.targettype = ROLE_QUOTA;

		LWLockAcquire(diskquota_locks.quota_state_lock, LW_SHARED);
		state = (DiskQuotaStateEntry *) hash_search(disk_quota_state_map,
													&statekey,
													HASH_FIND,
													&found);
		if (found && state->used_bytes >= state->limit_bytes)
			role_state_exceeded = true;
		LWLockRelease(diskquota_locks.quota_state_lock);
	}

	if (ns_blacklisted || ns_state_exceeded)
	{
		DiskQuotaStateKey statekey;
		DiskQuotaStateEntry *state;
		bool found;
		bool still_exceeded = true;

		memset(&statekey, 0, sizeof(DiskQuotaStateKey));
		statekey.targetoid = nsOid;
		statekey.databaseoid = MyDatabaseId;
		statekey.targettype = NAMESPACE_QUOTA;

		LWLockAcquire(diskquota_locks.quota_state_lock, LW_SHARED);
		state = (DiskQuotaStateEntry *) hash_search(disk_quota_state_map,
													&statekey,
													HASH_FIND,
													&found);
		if (found && state->used_bytes < state->limit_bytes)
			still_exceeded = false;
		LWLockRelease(diskquota_locks.quota_state_lock);

		if (still_exceeded)
		{
			elog(LOG,
				 "[diskquota][blackmap] schema target=%u db=%u name=%s",
				 nsOid,
				 MyDatabaseId,
				 nsName != NULL ? nsName : "<unknown>");
			ereport(ERROR,
					(errcode(ERRCODE_DISK_FULL),
					 errmsg("schema's disk space quota exceeded with name:%s",
							nsName != NULL ? nsName : "<unknown>")));
			return false;
		}
	}

	if (role_blacklisted || role_state_exceeded)
	{
		DiskQuotaStateKey statekey;
		DiskQuotaStateEntry *state;
		bool found;
		bool still_exceeded = true;

		memset(&statekey, 0, sizeof(DiskQuotaStateKey));
		statekey.targetoid = ownerOid;
		statekey.databaseoid = MyDatabaseId;
		statekey.targettype = ROLE_QUOTA;

		LWLockAcquire(diskquota_locks.quota_state_lock, LW_SHARED);
		state = (DiskQuotaStateEntry *) hash_search(disk_quota_state_map,
													&statekey,
													HASH_FIND,
													&found);
		if (found && state->used_bytes < state->limit_bytes)
			still_exceeded = false;
		LWLockRelease(diskquota_locks.quota_state_lock);

		if (still_exceeded)
		{
			elog(LOG,
				 "[diskquota][blackmap] role target=%u db=%u name=%s",
				 ownerOid,
				 MyDatabaseId,
				 ownerName != NULL ? ownerName : "<unknown>");
			ereport(ERROR,
					(errcode(ERRCODE_DISK_FULL),
					 errmsg("role's disk space quota exceeded with name:%s",
							ownerName != NULL ? ownerName : "<unknown>")));
			return false;
		}
	}

	return true;
}

/*
 * invalidate all black entry with a specific dbid in SHM
 */
void
diskquota_invalidate_db(Oid dbid)
{
	BlackMapEntry * entry;
	DiskQuotaStateEntry *state_entry;
	HASH_SEQ_STATUS iter;
	LWLockAcquire(diskquota_locks.black_map_lock, LW_EXCLUSIVE);
	hash_seq_init(&iter, disk_quota_black_map);
	while ((entry = hash_seq_search(&iter)) != NULL)
	{
		if (entry->databaseoid == dbid)
		{
			hash_search(disk_quota_black_map, entry, HASH_REMOVE, NULL);
		}
	}
	LWLockRelease(diskquota_locks.black_map_lock);

	LWLockAcquire(diskquota_locks.quota_state_lock, LW_EXCLUSIVE);
	hash_seq_init(&iter, disk_quota_state_map);
	while ((state_entry = hash_seq_search(&iter)) != NULL)
	{
		if (state_entry->key.databaseoid == dbid)
			hash_search(disk_quota_state_map, &state_entry->key, HASH_REMOVE, NULL);
	}
	LWLockRelease(diskquota_locks.quota_state_lock);
}

/*
 * Build the directory path used for minimum-quota reserve files.
 */
static char *
get_min_quota_reserve_dir(void)
{
	return psprintf("%s/%s", DataDir, MIN_QUOTA_RESERVE_DIR);
}

#if !(defined(HAVE_POSIX_FALLOCATE) && defined(__linux__))
/*
 * Fill a reserve file with zeroes up to target_bytes.
 *
 * This is the portable fallback for platforms without posix_fallocate(), such
 * as Windows.  FileTruncate() alone can create a sparse file, which would not
 * actually reserve filesystem space.  Writing zeroes forces the filesystem to
 * allocate blocks while still using PostgreSQL's File API.
 */
static int
write_zeroes_to_reserve_file(File file, int64 target_bytes)
{
	char	   *zerobuf;
	int64		offset = 0;

	if (target_bytes <= 0)
		return 0;

	zerobuf = (char *) palloc0(DISKQUOTA_RESERVE_WRITE_CHUNK_SIZE);

	while (offset < target_bytes)
	{
		int			amount;
		int			written;

		if (target_bytes - offset > DISKQUOTA_RESERVE_WRITE_CHUNK_SIZE)
			amount = DISKQUOTA_RESERVE_WRITE_CHUNK_SIZE;
		else
			amount = (int) (target_bytes - offset);

		written = FileWrite(file,
							zerobuf,
							amount,
							(off_t) offset,
							WAIT_EVENT_DATA_FILE_WRITE);
		if (written != amount)
		{
			if (written >= 0)
				errno = ENOSPC;
			pfree(zerobuf);
			return -1;
		}

		offset += amount;
	}

	pfree(zerobuf);
	return 0;
}
#endif

/*
 * Check whether expanding one reserve file would keep the configured amount
 * of free disk space available on the reserve directory's filesystem.
 *
 * The existing reserve is measured by allocated filesystem blocks, not logical
 * file length.  A failed preallocation can leave a sparse file, and sparse
 * bytes cannot be borrowed later to protect a min-quota target.
 */
static bool
min_quota_reserve_has_space(const char *dir, const char *path,
							int64 target_bytes)
{
	struct statvfs vfsbuf;
	int64 current_bytes = 0;
	int64 extra_bytes;
	int64 free_bytes;
	int64 block_size;
	int64 min_free_bytes;

	if (diskquota_min_quota_free_space <= 0 || target_bytes <= 0)
		return true;

	if (get_reserve_file_allocated_bytes(path, &current_bytes))
		;
	else if (errno != ENOENT)
	{
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not stat reserve file \"%s\": %m", path)));
		return false;
	}

	if (target_bytes <= current_bytes)
		return true;

	/* Only newly allocated reserve blocks need to be compared with df space. */
	extra_bytes = target_bytes - current_bytes;

	if (statvfs(dir, &vfsbuf) != 0)
	{
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("could not stat filesystem for reserve dir \"%s\": %m", dir)));
		return false;
	}

	block_size = vfsbuf.f_frsize > 0 ? vfsbuf.f_frsize : vfsbuf.f_bsize;
	free_bytes = (int64) vfsbuf.f_bavail * block_size;
	min_free_bytes = (int64) diskquota_min_quota_free_space * 1024 * 1024;

	if (free_bytes - extra_bytes >= min_free_bytes)
		return true;

	ereport(ERROR,
			(errcode(ERRCODE_DISK_FULL),
			 errmsg("not enough free disk space to set min quota"),
			 errdetail("Available bytes: %lld, requested additional reserve bytes: %lld, required remaining free bytes: %lld.",
					   (long long) free_bytes,
					   (long long) extra_bytes,
					   (long long) min_free_bytes)));
	return false;
}

/*
 * Return the real filesystem blocks consumed by one reserve file.
 *
 * st_size can be larger than the space that is actually restorable if earlier
 * fallocate attempts failed and left a sparse tail behind.
 */
static bool
get_reserve_file_allocated_bytes(const char *path, int64 *allocated_bytes)
{
	struct stat st;

	if (stat(path, &st) != 0)
		return false;

#if defined(HAVE_POSIX_FALLOCATE) && defined(__linux__)
	/*
	 * POSIX reports st_blocks in 512-byte units.  On Linux this can differ
	 * from st_size when a failed fallocate left a sparse tail.
	 */
	*allocated_bytes = (int64) st.st_blocks * 512;
#else
	/*
	 * Windows and other fallback paths build reserve files by writing zeroes,
	 * so the logical size is the best portable measure of reserved space.
	 */
	*allocated_bytes = (int64) st.st_size;
#endif
	return true;
}

/*
 * Cap a recomputed reserve target to currently available filesystem space.
 *
 * reconcile_min_quota_reserve_files() may run after a protected write aborts
 * and releases less space than the configured minimum gap.  In that case,
 * reserve whatever space is available instead of asking the resize primitive
 * to allocate more than the filesystem can currently provide.
 */
static void
cap_min_quota_reserve_to_available_space(const char *dir, QuotaType type,
										 Oid targetoid, int64 *reserve_bytes)
{
	char		path[MAXPGPATH];
	struct statvfs vfsbuf;
	int64		current_bytes = 0;
	int64		free_bytes;
	int64		block_size;
	int64		max_reserve_bytes;

	if (statvfs(dir, &vfsbuf) != 0)
		return;

	snprintf(path, sizeof(path), "%s/%s_%u_%u.reserve",
			 dir,
			 type == NAMESPACE_QUOTA ? "nsp" : "rol",
			 MyDatabaseId,
			 targetoid);

	if (!get_reserve_file_allocated_bytes(path, &current_bytes))
		current_bytes = 0;

	if (*reserve_bytes <= current_bytes)
		return;

	block_size = vfsbuf.f_frsize > 0 ? vfsbuf.f_frsize : vfsbuf.f_bsize;
	free_bytes = (int64) vfsbuf.f_bavail * block_size;
	max_reserve_bytes = current_bytes + free_bytes;
	if (*reserve_bytes > max_reserve_bytes)
		*reserve_bytes = max_reserve_bytes;
}

/*
 * Resize one reserve file so the filesystem keeps the requested free space
 * unavailable to other consumers.
 *
 * SQL-facing min-quota changes pass check_free_space=true to avoid consuming
 * the DBA-configured safety margin.  Runtime restore paths pass false because
 * they are rebuilding space previously borrowed by the protected target.
 */
static void
adjust_min_quota_reserve_file(QuotaType type, Oid targetoid, int64 target_bytes,
							  bool check_free_space)
{
	char	   *dir = get_min_quota_reserve_dir();
	char		path[MAXPGPATH];
	File		file;
	off_t		current_size;

	if (MakePGDirectory(dir) != 0 && errno != EEXIST)
	{
		elog(WARNING, "cannot create reserve dir \"%s\": %m", dir);
		pfree(dir);
		return;
	}

	snprintf(path, sizeof(path), "%s/%s_%u_%u.reserve",
			 dir,
			 type == NAMESPACE_QUOTA ? "nsp" : "rol",
			 MyDatabaseId,
			 targetoid);

	if (check_free_space && !min_quota_reserve_has_space(dir, path, target_bytes))
	{
		pfree(dir);
		return;
	}

	/* The reserve file name is stable per database and quota target. */
	file = PathNameOpenFile(path, O_RDWR | O_CREAT | PG_BINARY);
	if (file < 0)
	{
		elog(WARNING, "cannot open reserve file \"%s\": %m", path);
		pfree(dir);
		return;
	}

	current_size = FileSize(file);
	if (current_size < 0)
	{
		elog(WARNING, "cannot stat reserve file \"%s\": %m", path);
		FileClose(file);
		pfree(dir);
		return;
	}

	if (target_bytes <= current_size)
	{
		/* Shrinking always returns any backed blocks beyond target_bytes. */
		if (FileTruncate(file, target_bytes, WAIT_EVENT_DATA_FILE_TRUNCATE) != 0)
			elog(WARNING, "cannot truncate reserve file \"%s\": %m", path);
	}
	else
	{
		bool		allocated = true;

#if defined(HAVE_POSIX_FALLOCATE) && defined(__linux__)
		/*
		 * Do not extend the logical file size unless allocation succeeds.  If
		 * fallocate fails on a full filesystem, a sparse tail would make later
		 * FileSize()-based reserve release appear larger than the real space
		 * available to borrow.
		 */
		int err = posix_fallocate(FileGetRawDesc(file), 0, target_bytes);

		if (err != 0)
		{
			errno = err;
			elog(WARNING, "cannot preallocate reserve file \"%s\": %m", path);
			allocated = false;
		}
#else
		/*
		 * Windows has no posix_fallocate() equivalent in PostgreSQL's file
		 * layer, so write zeroes to make the reserve file consume real space.
		 */
		if (write_zeroes_to_reserve_file(file, target_bytes) != 0)
		{
			elog(WARNING, "cannot preallocate reserve file \"%s\": %m", path);
			allocated = false;
		}
#endif
		if (allocated &&
			FileTruncate(file, target_bytes, WAIT_EVENT_DATA_FILE_TRUNCATE) != 0)
			elog(WARNING, "cannot resize reserve file \"%s\": %m", path);
	}

	FileClose(file);
	pfree(dir);
}

/*
 * Public wrapper used by SQL-facing quota changes to resize reserve files.
 */
void
resize_min_quota_reserve_file(QuotaType type, Oid targetoid, int64 target_bytes)
{
	adjust_min_quota_reserve_file(type, targetoid, target_bytes, true);
}

/*
 * Release already-reserved filesystem space for one quota target.
 *
 * This shrinks the target's reserve file by up to bytes, but never below zero.
 * The caller is expected to invoke it only when a real file-growth write is
 * about to consume space on behalf of that target.
 */
int64
release_min_quota_reserve_space(QuotaType type, Oid targetoid, int64 bytes)
{
	char	   *dir;
	char		path[MAXPGPATH];
	File		file;
	off_t		current_size;
	int64		allocated_bytes;
	int64		allocated_after;
	int64		restorable_bytes;
	off_t		target_size;
	int64		released_bytes = 0;

	if (!OidIsValid(targetoid) || bytes <= 0)
		return 0;

	dir = get_min_quota_reserve_dir();
	snprintf(path, sizeof(path), "%s/%s_%u_%u.reserve", dir,
			 type == NAMESPACE_QUOTA ? "nsp" : "rol",
			 MyDatabaseId,
			 targetoid);

	file = PathNameOpenFile(path, O_RDWR | PG_BINARY);
	if (file < 0)
	{
		pfree(dir);
		return 0;
	}

	current_size = FileSize(file);
	if (current_size < 0)
	{
		elog(WARNING, "cannot stat reserve file \"%s\": %m", path);
		FileClose(file);
		pfree(dir);
		return 0;
	}

	if (!get_reserve_file_allocated_bytes(path, &allocated_bytes))
	{
		elog(WARNING, "cannot stat reserve file \"%s\": %m", path);
		FileClose(file);
		pfree(dir);
		return 0;
	}

	/* Never promise more borrowable space than the file really allocated. */
	restorable_bytes = Min((int64) current_size, allocated_bytes);
	target_size = Max(restorable_bytes - bytes, 0);
	/*
	 * Shrink only through bytes that are backed by real blocks.  Truncating a
	 * sparse tail would change st_size without returning usable filesystem
	 * space, which would incorrectly let other targets write.
	 */
	if (target_size != current_size &&
		FileTruncate(file, target_size, WAIT_EVENT_DATA_FILE_TRUNCATE) != 0)
		elog(WARNING, "cannot shrink reserve file \"%s\": %m", path);
	else if (get_reserve_file_allocated_bytes(path, &allocated_after))
		/* Caller records this value for temp-file restore. */
		released_bytes = Max(allocated_bytes - allocated_after, 0);

	FileClose(file);
	pfree(dir);
	return released_bytes;
}

/*
 * Restore reserve space that was temporarily borrowed for files that do not
 * remain part of the quota target's persistent usage, such as query temp files.
 */
void
restore_min_quota_reserve_space(QuotaType type, Oid targetoid, int64 bytes)
{
	char	   *dir;
	char		path[MAXPGPATH];
	File		file;
	off_t		current_size;

	if (!OidIsValid(targetoid) || bytes <= 0)
		return;

	dir = get_min_quota_reserve_dir();
	snprintf(path, sizeof(path), "%s/%s_%u_%u.reserve", dir,
			 type == NAMESPACE_QUOTA ? "nsp" : "rol",
			 MyDatabaseId,
			 targetoid);

	file = PathNameOpenFile(path, O_RDWR | PG_BINARY);
	if (file < 0)
	{
		pfree(dir);
		return;
	}

	current_size = FileSize(file);
	FileClose(file);
	if (current_size < 0)
	{
		elog(WARNING, "cannot stat reserve file \"%s\": %m", path);
		pfree(dir);
		return;
	}

	pfree(dir);
	/* Restore by expanding from the current logical size. */
	adjust_min_quota_reserve_file(type, targetoid, current_size + bytes, false);
}

/*
 * Recompute all minimum-quota reserve files after the worker refreshes usage.
 */
void
reconcile_min_quota_reserve_files(void)
{
	HASH_SEQ_STATUS iter;
	QuotaLimitEntry *quota_entry;
	char	   *dir = get_min_quota_reserve_dir();

	hash_seq_init(&iter, namespace_quota_limit_map);
	while ((quota_entry = hash_seq_search(&iter)) != NULL)
	{
		NamespaceSizeEntry *nsentry;
		bool found;
		int64 used_bytes = 0;
		int64 reserve_bytes;

		if (quota_entry->minlimitsize <= 0)
		{
			adjust_min_quota_reserve_file(NAMESPACE_QUOTA, quota_entry->targetoid, 0, false);
			continue;
		}

		nsentry = (NamespaceSizeEntry *) hash_search(namespace_size_map,
												 &quota_entry->targetoid,
												 HASH_FIND,
												 &found);
		if (found)
			used_bytes = nsentry->totalsize;
		/* Reserve only the gap between configured minimum and current usage. */
		reserve_bytes = quota_entry->minlimitsize * 1024 * 1024 - used_bytes;
		if (reserve_bytes < 0)
			reserve_bytes = 0;
		cap_min_quota_reserve_to_available_space(dir, NAMESPACE_QUOTA,
												 quota_entry->targetoid,
												 &reserve_bytes);
		adjust_min_quota_reserve_file(NAMESPACE_QUOTA, quota_entry->targetoid, reserve_bytes, false);
	}

	hash_seq_init(&iter, role_quota_limit_map);
	while ((quota_entry = hash_seq_search(&iter)) != NULL)
	{
		RoleSizeEntry *rolentry;
		bool found;
		int64 used_bytes = 0;
		int64 reserve_bytes;

		if (quota_entry->minlimitsize <= 0)
		{
			adjust_min_quota_reserve_file(ROLE_QUOTA, quota_entry->targetoid, 0, false);
			continue;
		}

		rolentry = (RoleSizeEntry *) hash_search(role_size_map,
											 &quota_entry->targetoid,
											 HASH_FIND,
											 &found);
		if (found)
			used_bytes = rolentry->totalsize;
		/* Reserve only the gap between configured minimum and current usage. */
		reserve_bytes = quota_entry->minlimitsize * 1024 * 1024 - used_bytes;
		if (reserve_bytes < 0)
			reserve_bytes = 0;
		cap_min_quota_reserve_to_available_space(dir, ROLE_QUOTA,
												 quota_entry->targetoid,
												 &reserve_bytes);
		adjust_min_quota_reserve_file(ROLE_QUOTA, quota_entry->targetoid, reserve_bytes, false);
	}

	pfree(dir);
}

/*
 * Truncate every reserve file when a worker exits or reserve files are reset.
 */
static void
truncate_all_min_quota_files(void)
{
	char *dir = get_min_quota_reserve_dir();
	DIR *d = AllocateDir(dir);
	struct dirent *de;

	if (d == NULL)
	{
		pfree(dir);
		return;
	}

	while ((de = ReadDir(d, dir)) != NULL)
	{
		char path[MAXPGPATH];
		File file;

		if (de->d_name[0] == '.')
			continue;
		snprintf(path, sizeof(path), "%s/%s", dir, de->d_name);
		/* Truncation releases the reserved filesystem blocks. */
		file = PathNameOpenFile(path, O_RDWR | PG_BINARY);
		if (file >= 0)
		{
			(void) FileTruncate(file, 0, WAIT_EVENT_DATA_FILE_TRUNCATE);
			FileClose(file);
		}
	}

	FreeDir(d);
	pfree(dir);
}

/*
 * Public cleanup entrypoint for the worker shutdown path.
 */
void
clear_min_quota_reserve_files(void)
{
	truncate_all_min_quota_files();
}
