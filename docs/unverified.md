# Outstanding host checks

S000 has correctness evidence from a reduced host. Full H1 validation is still pending for the measured CPU services, private port 5433, side-by-side runs, noise calibration, and the RB-0 baseline. The noisy-host case and end-to-end timing also remain open.

The S002 seed builder still needs a ZFS run with the 1 GiB fixture, a verified block size and read-only snapshot, and the regression suite. S003 still needs host verification of branch startup and cleanup, crash drills, undo, and the seed checksum across 100 branch cycles on ZFS.

S003 uses the `zfs` command for branch operations. The cost of those calls remains to be measured on H1 against BM-04.a.

H1 budget evidence for BM-00, BM-01.c, BM-04.a and BM-12.b remains outstanding. Local and hosted software checks cover a narrower scope.
