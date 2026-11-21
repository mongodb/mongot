package com.xgen.mongot.circuitbreaker;

/** One GC's untracked heap, in bytes, and the time it was sampled, in epoch milliseconds. */
record UntrackedHeapSample(long untrackedBytes, long atMs) {}
