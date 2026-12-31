#pragma once

namespace pgducklake {

extern char *default_table_path;
extern char *metadata_schema;
extern char *allowed_directories;
extern char *azure_transport_option_type;
extern double vacuum_delete_threshold;
extern bool ctas_skip_data;

extern bool enable_metadata_sync;

extern char *superuser_role;
extern char *writer_role;
extern char *reader_role;

extern bool maintenance_enabled;
extern int maintenance_naptime;
extern int maintenance_max_workers;
extern bool maintenance_flush_inlined_data;
extern bool maintenance_flush_volatile_buffer;
extern bool maintenance_expire_snapshots;
extern bool maintenance_cleanup_old_files;

extern int max_worker_sessions;
extern int worker_threads;
extern int worker_memory_limit;
extern char *worker_temp_directory;
extern char *worker_oom_score_adj;
extern char *worker_duckdb_settings;
extern int worker_page_size;
extern int worker_arena_pages;
extern int worker_reserved_pages;

void InitGUCs();

} // namespace pgducklake
