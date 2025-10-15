#!/usr/bin/perl
use Data::Dumper;
my %stuff=qw(thing1 value1 thing2 value2 thing3 value3);


print Dumper(join(',',map{ sprintf("%s=%s", $_, $stuff{$_}) } keys %stuff));
