# Copyright (c) 2026, PostgreSQL Global Development Group
#
# Test that the autoprewarm leader follows shared buffer pool resizes in both
# directions, starting from either the larger or the smaller size.

use strict;
use warnings;
use PostgreSQL::Test::Cluster;
use PostgreSQL::Test::Utils;
use Test::More;

plan skip_all => "resizable shared memory not supported by this build"
  if $ENV{have_resizable_shmem} eq 'no';

my $small = 256;
my $large = 1024;

# Test relies on a debug1 log message from the autoprewarm leader to detect when
# it has dumped buffer cache.
my $node = PostgreSQL::Test::Cluster->new('main');
$node->init;
$node->append_conf(
	'postgresql.conf', qq{
shared_preload_libraries = 'pg_prewarm'
pg_prewarm.autoprewarm = on
pg_prewarm.autoprewarm_interval = 1s
shared_buffers = $large
max_shared_buffers = $large
log_min_messages = 'warning, bgworker:debug1'
});
$node->start;

my $dump_pattern =
  qr/autoprewarm leader\[\d+\].*wrote block details for \d+ blocks/;

# Wait for the next autoprewarm leader dump, or a crash, logged after the given
# log offset.  Return true if the leader dumped.
sub wait_for_dump
{
	my ($offset) = @_;

	$node->wait_for_log(qr/$dump_pattern|was terminated by signal/, $offset);
	return slurp_file($node->logfile, $offset) =~ $dump_pattern;
}

# Resize the buffer pool and check that the autoprewarm leader dumps afterwards.
sub resize_and_dump
{
	my ($size, $scenario) = @_;

	$node->safe_psql('postgres', "ALTER SYSTEM SET shared_buffers = '$size'");
	$node->reload;
	is($node->safe_psql('postgres', 'SELECT pg_resize_shared_buffers()'),
		't', "$scenario: resize to $size buffers");
	ok( wait_for_dump(-s $node->logfile),
		"$scenario: autoprewarm leader dumps after resizing to $size buffers"
	);
}

# Start larger, shrink and expand again.
wait_for_dump(0);
resize_and_dump($small, 'started larger');
resize_and_dump($large, 'started larger');

# Start smaller, expand and shrink again.
$node->safe_psql('postgres', "ALTER SYSTEM SET shared_buffers = '$small'");
$node->restart;
wait_for_dump(-s $node->logfile);
resize_and_dump($large, 'started smaller');
resize_and_dump($small, 'started smaller');

done_testing();
