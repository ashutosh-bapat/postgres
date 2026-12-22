# Copyright (c) 2026, PostgreSQL Global Development Group
#
# pg_buffercache_os_pages() vs resizing shared buffer pool

use strict;
use warnings;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

plan skip_all => "resizable shared memory not supported by this build"
  if $ENV{have_resizable_shmem} eq 'no';
plan skip_all => "injection points not supported by this build"
  if $ENV{enable_injection_points} ne 'yes';

my $small_size = 512;
my $large_size = 2048;
my $injection_point = 'pg-buffercache-os-pages-before-scan';
my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', qq{
shared_preload_libraries = 'injection_points'
shared_buffers = $small_size
max_shared_buffers = $large_size
});
$node->start;

$node->safe_psql('postgres', 'CREATE EXTENSION injection_points');
$node->safe_psql('postgres', 'CREATE EXTENSION pg_buffercache');

# The tests start a background session which runs pg_buffercache_os_pages() and
# pauses it after allocating memory for its result. While it is paused a buffer
# pool resize session is started. The pg_buffercache_os_pages() delays
# acknowledgement of buffer pool resize barrier. This blocks the resize session
# that waits for the barrier to be acknowledged. The test verifies that the
# resize operation does not change the buffer pool size while
# pg_buffercache_os_pages() performs its scan and also that cancelling the
# function lets resize continue correctly afterwards. Since query cancellation
# raises an error, it also verifies that the barrier is acknowledged correctly
# even in the presence of errors.

# Run pg_buffercache_os_pages() and pause it after it allocates memory for its
# result.
sub start_inspection
{
	# Don't let psql exit on error, so that a canceled inspection leaves its
	# backend connected.
	my $inspector = $node->background_psql('postgres', on_error_stop => 0);
	$inspector->query_safe('SELECT injection_points_set_local()',
		verbose => 0);
	$inspector->query_safe(
		"SELECT injection_points_attach('$injection_point', 'wait')",
		verbose => 0);
	# Cache the backend PID so that it's available when the
	# pg_buffercache_os_pages() is paused.
	$inspector->backend_pid;
	$inspector->query_until(
		qr/starting inspection/, q{
\echo starting inspection
SELECT count(DISTINCT bufferid) AS buffer_count, max(bufferid) AS max_bufferid
FROM pg_buffercache_os_pages \gset
});
	$node->wait_for_event('client backend', $injection_point);
	return $inspector;
}

# Start a buffer resize session and wait for it to block on
# PROCSIGNAL_BARRIER_BUFFER_POOL_SIZE barrier acknowledgement. Wait event of the
# ProcSignalBarrier does not identify the specific barrier it is waiting for. In
# order to make sure that the resize session is indeed waiting for the buffer
# pool size barrier, we first make the resizer wait on an injection point after
# the barrier is sent, wake it up from there and then check that it is waiting
# for the ProcSignalBarrier event.
sub start_resize
{
	my ($target_size) = @_;
	my $resize_point = 'pgrsb-buffer-pool-size-barrier-sent';

	$node->safe_psql('postgres',
		"ALTER SYSTEM SET shared_buffers = $target_size");
	$node->reload;

	my $resizer = $node->background_psql('postgres');
	$resizer->query_safe('SELECT injection_points_set_local()', verbose => 0);
	$resizer->query_safe(
		"SELECT injection_points_attach('$resize_point', 'wait')",
		verbose => 0);
	# Cache the backend PID so that it's available while the resize is paused.
	$resizer->backend_pid;
	$resizer->query_until(
		qr/starting resize/, q{
\echo starting resize
SELECT pg_resize_shared_buffers() AS resize_result \gset
});
	$node->wait_for_event('client backend', $resize_point);
	$node->safe_psql('postgres',
		"SELECT injection_points_wakeup('$resize_point')");
	my $pid = $resizer->backend_pid;
	ok( $node->poll_query_until(
			'postgres',
			"SELECT wait_event = 'ProcSignalBarrier' FROM pg_stat_activity WHERE pid = $pid"
		),
		"resize to $target_size waits for the buffer pool size barrier");
	return $resizer;
}

# Test that the resize operation in the given background session succeeded.
sub finish_resize
{
	my ($resizer, $target_size) = @_;
	is($resizer->query_safe(q(\echo :resize_result)),
		't', "resize to $target_size completes successfully");
	$resizer->quit;
}

# Test shrinking and expanding the buffer pool while pg_buffercache_os_pages()
# is running.
for my $resize ([ $small_size, $large_size ], [ $large_size, $small_size ])
{
	my ($initial_size, $target_size) = @$resize;
	my $inspector = start_inspection();
	my $resizer = start_resize($target_size);

	$node->safe_psql('postgres',
		"SELECT injection_points_wakeup('$injection_point')");
	finish_resize($resizer, $target_size);
	is( $inspector->query_safe(q(\echo :buffer_count :max_bufferid)),
		"$initial_size $initial_size",
		"pg_buffercache_os_pages reports the $initial_size-buffer pool it started with"
	);
	$inspector->quit;
}

# Verify that cancelling the pg_buffercache_os_pages() lets waiting resize
# operations proceed and succeed.
my $inspector = start_inspection();
my $resizer = start_resize($large_size);
is( $node->safe_psql(
		'postgres',
		'SELECT pg_cancel_backend(' . $inspector->backend_pid . ')'),
	't',
	'cancel pg_buffercache_os_pages() while resize waits');
ok( pump_until(
		$inspector->{run}, $inspector->{timeout},
		\$inspector->{stderr}, qr/canceling statement due to user request/),
	'pg_buffercache_os_pages() is canceled');
$inspector->{stderr} = '';
finish_resize($resizer, $large_size);

$node->safe_psql('postgres', "ALTER SYSTEM SET shared_buffers = $small_size");
$node->reload;
is($node->safe_psql('postgres', 'SELECT pg_resize_shared_buffers()'),
	't', 'a subsequent resize succeeds after cancellation');
$inspector->quit;

done_testing();
