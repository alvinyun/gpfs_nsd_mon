#!/usr/bin/env python
import sys

assert(len(sys.argv) > 1)
cq_file=sys.argv[1]

lines=open(cq_file).readlines()
lines=map(lambda x: x.rstrip(), lines)
print ' '.join(lines)
