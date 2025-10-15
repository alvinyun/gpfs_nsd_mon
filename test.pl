use LWP::UserAgent;
use Data::Dumper;
use Time::HiRes qw/clock_gettime/;
use strict;
use warnings;
use threads;
use threads::shared;

my %h :shared;

# = (
#	'mynsd' => { 'thing1' => 'val1', 'thing2' => 'val2' },
#);

sub mythread {
	for (my $i=0; $i<300; $i++) {
		my $r=rand();
		if ( ! defined($h{$r}) ) {
			my %h2 :shared;
			$h2{$r}=(%h2);
		}

		$h{$r}{rand()}="foobar";
	}

}

my @threads;
for (my $i=0; $i<32; $i++) {
	$threads[$i]=threads->create('mythread');
}
for (my $i=0; $i<32; $i++) {
	$threads[$i]->join();
}
print Dumper(\%h);
