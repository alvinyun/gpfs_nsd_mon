#!/usr/bin/perl
use strict;
use warnings;
use IPC::Run qw(start pump);
use Data::Dumper;
use LWP::UserAgent;
use LWP::ConnCache;
use threads;
use threads::shared;
use Thread::Queue;
use Time::HiRes qw/clock_gettime CLOCK_MONOTONIC/;
use URI::Escape;
use Time::HiRes::Sleep::Until;
use Storable qw/freeze thaw/;

my $conn_cache;
my $q;
my $final_out;
my %r;
my %w;
my %n;
my %nsd_info;
my @mmpmon_cmds;
my $nsd_info_store :shared;
my $mmpmon_cmds_store :shared;
my $config_wait :shared;

sub get_nsd_nodes {
	my @output=`/usr/lpp/mmfs/bin/mmlsnode -N nsdnodes 2>&1`;
	@output=map{ chomp; $_ } @output;
	my $rc=$?;
	if ( $rc != 0 ) {
		die "Non-zero exit status from mmlsnode. Output from mmlsnode below:\n" . join("\n",@output);
	}
	return @output;
}

sub get_gpfs_nsd_info {
	my %nsd_info;
	my $command="/usr/lpp/mmfs/bin/mmsdrquery sdrq_nsd_info sdrq_nsd_name:sdrq_fs_name:sdrq_storage_pool:sdrq_disk_usage all norefresh 2>&1";
	my $pid=open(SDRQUERY, "$command |") or die "Couldn't execute mmsdrquery: $!";

	while(<SDRQUERY>) {
		chomp;
		if ( /^mmsdrquery:sdrq_nsd_info:([0-9]+):([0-9]+):::([^:]+):([^:]+):([^:]+):([^:]+):/ ) {
			my $header=$1;
			my $version=$2;

			my $nsd_name=$3;
			my $fs_name=$4;
			my $storage_pool=$5;
			my $disk_usage=$6;

			if ( $fs_name eq "(free disk)" ) {
				$fs_name = "free_disk";
			}

			$nsd_info{$nsd_name}{'fs'}=$fs_name;
			$nsd_info{$nsd_name}{'pool'}=$storage_pool;
			$nsd_info{$nsd_name}{'usage'}=$disk_usage;
		} else {
			die "Unable to parse line: '$_'";
		}
	}

	close(SDRQUERY);
	#wait $pid;

	my $rc=$?;
	if ( $rc != 0 ) {
		die "Non-zero exit status ($rc) from mmlsnode";
	}

	return %nsd_info;
}

sub build_mmpmon_cmds(@) {
	my @nsd_nodes=@_;
	my $command="nlist new %s";
	my $nodeCmd = "nlist new";
	my $nodeCmdLenBase = length($nodeCmd);
	my $nodeCmdLenLimit = 500;
	my @nodeCmds;

	foreach my $nodeName (@nsd_nodes) {
		chomp($nodeName);

		if (length($nodeCmd) + length($nodeName) + 2 > $nodeCmdLenLimit) {
			if (length($nodeCmd) == $nodeCmdLenBase) {
				print STDERR "Specified node name too large: $nodeName\n";
				exit(1);
			}

			push(@nodeCmds, $nodeCmd);

			$nodeCmd = "nlist add";
			$nodeCmdLenBase = length($nodeCmd);
		}

		$nodeCmd .= " " . $nodeName;
	}

	if (length($nodeCmd) > $nodeCmdLenBase) {
		push(@nodeCmds, $nodeCmd);
	}

	push(@nodeCmds,"nsd_ds");

	return @nodeCmds;

}

sub post_to_influxdb {
        my $data = shift;

        print STDOUT "DATA: $data\n";
        return;

        my $ua = LWP::UserAgent->new;
        $ua->agent("gpfs_nsd_mon/0.1 ");
	$ua->conn_cache($conn_cache);

        my $req = HTTP::Request->new(POST => 'http://borgmon1-ib:8086/write?db=gpfs&u=gpfs&p=panicatthediscogpfs&precision=s');
        #my $req = HTTP::Request->new(POST => 'http://borgmon1:8086/write?db=gpfs&u=gpfs&p=discogpfs&precision=s');
        $req->content_type('application/x-www-form-urlencoded');
        $req->content($data);

        my $res = $ua->request($req);

        # Check the outcome of the response
        print STDERR ("Failed to execute query '$data' against influxdb: " . $res->content) unless $res->is_success;
}


sub influx_thread {
	my @pending;
	my $t = clock_gettime(CLOCK_MONOTONIC);
	while(1) {
		my $foo = $q->dequeue_nb;
		if ( ! defined($foo) ) {
			sleep(1);
		} else {
			#print "Dequeued something\n";
			push(@pending, $foo);	
		}

		my $newt= clock_gettime(CLOCK_MONOTONIC);
		if ( ( $newt - $t > 1 && $#pending >= 0 ) or $#pending >= 1000 ) {
			post_to_influxdb(join("\n",@pending));
			#print join("\n",@pending) . "\n";
			@pending=();
			$t = $newt;
		}
	}
}


sub post2influx {
	my $metric=shift;
	my $value_ref=shift;
	my $tag_ref=shift;
	my $timestamp=shift;
	my @data;
	my $tags;
	my $values;

	foreach(keys %{$tag_ref}) {
		$tags .= sprintf(",%s=%s",$_,$$tag_ref{$_});
	}


	$values = join(',', map { sprintf("%s=%s", $_, $$value_ref{$_}) } keys %{$value_ref});

	#print "Enqueued something\n";
	$q->enqueue(sprintf("%s%s %s %s", $metric, $tags, $values, $timestamp));

	#post_to_influxdb(join('\n',@data));

}

sub process_nsd_ds {
	my $timestamp = $n{'_t_'};
	my $nsd = $n{'_d_'}; 
	my $nsd_server = $n{'_nn_'};

	#print "$nsd_server $dev $nsd $timestamp\n";

	my $fs = $nsd_info{$nsd}{'fs'};
	my $pool = $nsd_info{$nsd}{'pool'};
	my $usage = $nsd_info{$nsd}{'usage'};

	if ( ! defined($fs) ) {
		warn "Couldn't find filesystem for NSD $nsd";
		return 1;
	}

	if ( ! defined($pool) ) {
		warn "Couldn't find storage pool for NSD $nsd";
		return 1;
	}

	my %tags = (
		fs => $fs,
		pool => $pool,
		nsd => $nsd, 
		nsd_server => $nsd_server,		
		usage => $usage,
	);

	my %write_stats=(
		'longest_wait_time' => $w{'_ltw_'},
		'shortest_wait_time' => $w{'_stw_'},
		'wait_time' => $w{'_tw_'},
		'bytes' => $w{'_b_'},
		'ops' => $w{'_ops_'},
		'dev' => '"' . $n{'_dev_'} . '"',
	);

	my %read_stats=(
		'longest_wait_time' => $r{'_ltw_'},
		'shortest_wait_time' => $r{'_stw_'},
		'wait_time' => $r{'_tw_'},
		'bytes' => $r{'_b_'},
		'ops' => $r{'_ops_'},
		'dev' => '"' . $n{'_dev_'} . '"',
	);

	post2influx('read_stats', \%read_stats, \%tags, $timestamp);
	post2influx('write_stats', \%write_stats, \%tags, $timestamp);


	#%w=();
	#%r=();


}


sub refresh_configuration_thread {
	my $tmp_freeze;
	eval {
		my @cmds = build_mmpmon_cmds(get_nsd_nodes());
		$tmp_freeze = freeze \@cmds;

		# minimize amount of time that the lock is held 
		# by serializing and storing in separate steps
		lock($mmpmon_cmds_store);
		$mmpmon_cmds_store = $tmp_freeze;
	};
	if ( $@ ) {
		print "Error getting mmpmon commands: $@. Warning! Data may be stale.";
	}

	eval {
		my %nsd = get_gpfs_nsd_info();
		$tmp_freeze = freeze \%nsd;

		# minimize amount of time that the lock is held 
		# by serializing and storing in separate steps
		lock($nsd_info_store);
		$nsd_info_store = $tmp_freeze;
	};
	if ( $@ ) {
		print "Error getting nsd info: $@. Warning! Data may be stale.";
	}

	# Only used right now to notify that data has been initially loaded
	lock($config_wait);
	cond_signal($config_wait);
	
	sleep(300);

}

$q = new Thread::Queue;
$conn_cache = LWP::ConnCache->new;
$conn_cache->total_capacity([4]) ;

lock($config_wait);

my $ithr1 = threads->create('influx_thread') or die $!;
my $ithr2 = threads->create('refresh_configuration_thread') or die $!;

if (!cond_timedwait($config_wait, time()+10)) {
	die "Timeout waiting for initial configuration data";
}

{ 
	lock($mmpmon_cmds_store);
	@mmpmon_cmds = @{thaw($mmpmon_cmds_store)};
}
{
	lock($nsd_info_store);
	%nsd_info = %{thaw($nsd_info_store)};
}

print "INFO: Loaded initial configuration data\n";

print Dumper(\@mmpmon_cmds);
print Dumper(\%nsd_info);

my $su=Time::HiRes::Sleep::Until->new;
while(1) {

	# Sleep until the 10 second mark
	$su->mark(10);

	#my @mmpmon_cmd=qw(/usr/lpp/mmfs/bin/mmpmon -sp -d 8000 -r 14400);
	my @mmpmon_cmd=qw(/usr/lpp/mmfs/bin/mmpmon -sp -t 8);
	my $out;
	my $m = start \@mmpmon_cmd, '<pipe', \*MMPMON_IN, '>pipe', \*MMPMON_OUT;


	foreach (@mmpmon_cmds) {
		print MMPMON_IN $_ , "\n";
	}

	close(MMPMON_IN);
	pump $m;


	my $num_lines_read=0;
	my $last_print=clock_gettime(CLOCK_MONOTONIC);
	while(<MMPMON_OUT>) {
		chomp;
		my @parts=split;
		my $type=$parts[0];

		$num_lines_read+=1;

		next if ( $type eq "_nlist_");

		my %kv = @parts[1 .. $#parts];	

		if ( $type eq "_nsd_ds_" ) {
			if ( %w and %r ) {
				process_nsd_ds;
			}	

			%n=%kv;
			undef %w;
			undef %r;
		} elsif ( $type eq "_w_" ) {
			%w=%kv;
		} elsif ( $type eq "_r_" ) {
			%r=%kv;
		}
			
	}

	print "[DEBUG] Read $num_lines_read line(s) of output from mmpmon\n";
	if ( %w and %r ) {
		process_nsd_ds;
	}	
	$m->finish();

}
