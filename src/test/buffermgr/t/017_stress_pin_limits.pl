# Copyright (c) 2026, PostgreSQL Global Development Group
#
# Stress changing proportional pin limits with multiple read streams in each
# backend while shared_buffers is resized.

use strict;
use warnings;
use FindBin;
use lib $FindBin::RealBin;
use PostgreSQL::Test::Utils;
use Test::More;
use StressUtil;

plan skip_all => "resizable shared memory not supported by this build"
  if $ENV{have_resizable_shmem} eq 'no';

if (!$ENV{PG_TEST_EXTRA} || $ENV{PG_TEST_EXTRA} !~ /\bbufmgr_stress\b/)
{
	plan skip_all => "bufmgr_stress not enabled in PG_TEST_EXTRA";
}

# The buffer pool sizes are needed before the cluster exists, so find the
# block size from pg_config.h.
my ($block_size) =
  grep { check_pg_config("#define BLCKSZ $_\\b") } map { 1024 << $_ } 0 .. 5;
die "could not determine block size" unless defined $block_size;

# Each table has about four rows per page.  A sequential scan uses a bulk-read
# strategy only if its table has more than NBuffers / 4 pages, so the scans
# use one at the smaller buffer pool size but not at the larger, and switch
# strategy when the pool is resized.  Place the pool sizes five percent below
# and above the strategy threshold to limit shrinking to about ten percent,
# reducing pin contention during eviction.  This difference in the pool sizes is
# sufficient to trigger a change in the per backend pin limit.
my $rows_per_page = 4;
my $table_pages = 486;
my $rows = $table_pages * $rows_per_page;
my $padding_size = int($block_size / $rows_per_page) - 128;
my @buffer_sizes =
  (int($table_pages * 4 * 0.95), int($table_pages * 4 * 1.05));
my $clients = int($ENV{PG_TEST_RESIZE_STRESS_CLIENTS} // 10);
my $stress = StressUtil->new(
	buffer_sizes => \@buffer_sizes,
	application_name => 'pgbench_pin_limits_test',
	pgbench_clients => $clients,
	pgbench_scale => 10,
	pgbench_duration => 120,);
$stress->setup;

my $node = $stress->node;

# Separate table sets avoid clients warming the same pages for one another.
for my $tid (0 .. $clients - 1)
{
	for my $name (qw(a b c))
	{
		$node->safe_psql(
			'postgres', qq{
CREATE TABLE pin_${name}_$tid AS
	SELECT g AS id, repeat('x', $padding_size) AS padding
	FROM generate_series(1, $rows) g;
ANALYZE pin_${name}_$tid;
});
	}
}

my $pages = $node->safe_psql('postgres',
	"SELECT pg_relation_size('pin_a_0') / current_setting('block_size')::int"
);
ok( $pages > int($buffer_sizes[0] / 4) && $pages <= int($buffer_sizes[1] / 4),
	"workload table size ($pages pages) straddles the bulk-read strategy threshold"
);

# StressUtil splits clients between persistent and reconnecting pgbench
# processes. Map their local client IDs to disjoint table sets.
my $persistent_clients = int($clients / 2);
my $last_key = $rows - 1;

# We force a nested loop join so that inner relations are re-scanned.  We use a
# three way join so that there's a higher chance that different scans and
# rescans in the same query would see different pin limits if a resize
# coincides with the query.
my $workload_sql = qq{
\\set tid (:pgbench_id - 1) * $persistent_clients + :client_id
\\set key random(1, $last_key)
BEGIN;
SET LOCAL enable_hashjoin = off;
SET LOCAL enable_mergejoin = off;
SET LOCAL enable_material = off;
SET LOCAL enable_memoize = off;
SET LOCAL max_parallel_workers_per_gather = 0;
SET LOCAL effective_io_concurrency = 32;
SELECT count(*)
FROM pin_a_:tid a
JOIN pin_b_:tid b ON b.id = a.id
JOIN pin_c_:tid c ON c.id = a.id
WHERE a.id BETWEEN :key AND :key + 1;
COMMIT;
};

$stress->run(
	workload_sql => $workload_sql,
	workload_weight => 100,
	default_load_weight => 1,);

done_testing();
