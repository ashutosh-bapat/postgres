# Copyright (c) 2026, PostgreSQL Global Development Group
#
# Checkpointer vs resizing shared buffer pool

use strict;
use warnings;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

plan skip_all => "resizable shared memory not supported by this build"
  if $ENV{have_resizable_shmem} eq 'no';
plan skip_all => "injection points not supported by this build"
  if $ENV{enable_injection_points} ne 'yes';

# We intend to create a table larger than the small buffer pool size.
my $small_size = 512;
my $large_size = 2048;
my $rows = $small_size + 1;
my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;

# Disable the background writer so that only checkpointer writes out dirty
# buffers. Disable autovacuum so that it does not modify, or write out, pages
# of the test tables. Set a large checkpoint_timeout so that buffers dirtied
# once remain dirty until the test issues CHECKPOINT.
$node->append_conf(
	'postgresql.conf', qq{
shared_preload_libraries = 'injection_points'
shared_buffers = $small_size
max_shared_buffers = $large_size
bgwriter_lru_maxpages = 0
autovacuum = off
checkpoint_timeout = 1h
});
$node->start;

sub resize
{
	my ($size) = @_;

	$node->safe_psql('postgres', "ALTER SYSTEM SET shared_buffers = $size");
	$node->reload;
	is($node->safe_psql('postgres', 'SELECT pg_resize_shared_buffers()'),
		't', "resize to $size buffers");
	is( $node->safe_psql(
			'postgres',
			"SELECT setting FROM pg_settings WHERE name = 'shared_buffers'"),
		$size,
		"pg_settings reports $size buffers");
}

$node->safe_psql('postgres', 'CREATE EXTENSION injection_points');
$node->safe_psql('postgres', 'CREATE EXTENSION pg_buffercache');

# A table with more dirty pages than the shrunk pool has buffers.
$node->safe_psql('postgres',
	'CREATE TABLE large_tab (id int, pad text STORAGE PLAIN)');

# small_tab is created after large_tab and gets a higher relfilenode, so
# BufferSync() sorts its page after all pages of large_tab.  Hence the
# checkpointer writes it only if it processes all the collected buffers.
$node->safe_psql('postgres', 'CREATE TABLE small_tab (id int)');
is( $node->safe_psql(
		'postgres',
		"SELECT pg_relation_filenode('small_tab') > pg_relation_filenode('large_tab')"
	),
	't',
	'small_tab has a higher relfilenode than large_tab');

# Load the small_tab page while the pool is small, so that its buffer stays
# within the pool after the shrink.
$node->safe_psql('postgres', 'INSERT INTO small_tab VALUES (42)');
resize($large_size);

# Insert one row per page in large_tab so that it dirties more pages than the
# shrunk pool has buffers.
$node->safe_psql(
	'postgres', qq{
INSERT INTO large_tab
  SELECT i, repeat('x', current_setting('block_size')::int / 2)
  FROM generate_series(1, $rows) i});

# Make BufferSync() wait after it has collected buffer ids of all the dirty
# buffers.
$node->safe_psql('postgres',
	"SELECT injection_points_attach('buffer-sync-after-collection', 'wait')");
my $session = $node->background_psql('postgres');
$session->query_until(
	qr/starting checkpoint/, q{
\echo starting checkpoint
CHECKPOINT;
});
$node->wait_for_event('checkpointer', 'buffer-sync-after-collection');

# Nothing modifies or reads large_tab after the INSERT, so its pages cannot be
# dirtied again after the collection; a page that is dirty now was dirty during
# the collection and hence was collected.  A buffer flushed by any process would
# be clean now and fail this check.
my $dirty_count = q{SELECT count(*) FROM pg_buffercache
WHERE relfilenode = pg_relation_filenode('large_tab') AND relforknumber = 0
  AND isdirty};
is($node->safe_psql('postgres', $dirty_count),
	$rows, 'checkpointer collected more buffers than the shrunk pool holds');

# pg_buffercache numbers buffers from 1, so a bufferid above $small_size is
# beyond the shrunk pool.  After the shrink, the checkpointer has to skip
# those buffer IDs; their dirty pages are written when the shrink evicts them.
is( $node->safe_psql(
		'postgres', qq{SELECT max(bufferid) > $small_size FROM pg_buffercache
WHERE relfilenode = pg_relation_filenode('large_tab') AND relforknumber = 0
  AND isdirty}),
	't',
	'checkpointer collected buffers beyond the shrunk pool');

# The injection point's wait callback processes interrupts, so the waiting
# checkpointer absorbs the resize barriers.
resize($small_size);
my $small_tab_dirty = q{
SELECT isdirty FROM pg_buffercache
WHERE relfilenode = pg_relation_filenode('small_tab') AND relforknumber = 0};
is($node->safe_psql('postgres', $small_tab_dirty),
	't', 'small_tab page is dirty before the checkpoint writes buffers');
$node->safe_psql('postgres',
	q{SELECT injection_points_wakeup('buffer-sync-after-collection')});
$session->query_safe('SELECT 1');
$session->quit;

# Nothing reads small_tab, so if its buffer had been evicted the query would
# return no row.  A clean buffer means the checkpointer wrote it in place.
is($node->safe_psql('postgres', $small_tab_dirty),
	'f', 'checkpointer wrote small_tab page sorted after the first NBuffers');

# Discard the shared buffers without a shutdown checkpoint.  The inserts
# precede the redo point of the completed checkpoint, so crash recovery does
# not replay them; the data must have been written to disk.
$node->stop('immediate');
$node->start;
is( $node->safe_psql(
		'postgres', q{
SELECT count(DISTINCT id), min(id), max(id),
       bool_and(pad = repeat('x', current_setting('block_size')::int / 2))
FROM large_tab}),
	"$rows|1|$rows|t",
	'large_tab, including pages evicted by the shrink, survived restart');
is($node->safe_psql('postgres', 'TABLE small_tab'),
	'42', 'small_tab survived restart');

done_testing();
