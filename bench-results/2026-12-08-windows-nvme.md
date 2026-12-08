# Phase 1 development baseline, 2026-12-08

**Not a publishable result.** It breaks rules 2, 3 and 5 of
[the methodology](../docs/BENCHMARKING.md): Windows rather than Linux, data
that fits in the page cache, and a laptop that was not isolated. Use it to
compare later FerriteDB changes on this machine, not to rank engines.

| | |
|---|---|
| CPU | 13th Gen Intel Core i3-1315U, 8 threads |
| RAM | 7.7 GiB |
| Disk | Samsung MZAL4512HBLU-00BL2 NVMe SSD, NTFS |
| OS | Windows 11 |
| Commit | `491647e` (clean tree) |
| Command | `bench/run-baseline.sh bench-data/baseline.jsonl` |
| Raw reports | `2026-12-08-windows-nvme.jsonl` (425 runs, 5 per configuration) |

Values are 100 B, keys 16 B, one client thread, default engine options.
Cells are the median of five runs; throughput also shows min-max. The p99
column is the worst operation type of the workload. fjall preallocates a
64 MiB journal, which dominates its disk usage at this size.

## What it says about FerriteDB

* **Point reads are its weak spot:** about 44k ops/s on `readrandom` against
  260k-480k for the others. There is no block cache or bloom filter yet.
* **Range scans** are also behind LMDB, redb and fjall.
* **Buffered writes** are level with fjall and sled, but with no compaction
  FerriteDB is not paying a cost the other LSM may be paying.
* **Synced writes** are level with fjall and sled; LMDB is about 3x faster.

## Throughput, ops/s

| workload | durability | keys | ferritedb | fjall | lmdb | redb | sled |
|---|---|---|---|---|---|---|---|
| fillrandom | buffered | 200,000 | 73,658 (68,962-84,535) | 77,473 (71,211-79,239) | 16,916 (14,960-21,960) | 27,912 (25,865-29,490) | 73,548 (70,209-75,227) |
| fillseq | buffered | 200,000 | 104,518 (98,906-105,586) | 93,023 (88,085-100,429) | 24,793 (21,254-44,179) | 29,557 (29,247-30,410) | 100,189 (87,174-103,442) |
| overwrite | buffered | 200,000 | 74,521 (72,392-83,935) | 78,400 (70,821-83,026) | 21,638 (17,672-49,155) | 23,265 (21,034-23,576) | 89,857 (80,970-106,041) |
| readrandom | buffered | 200,000 | 44,029 (38,353-45,818) | 269,714 (182,818-310,257) | 482,866 (421,705-768,477) | 260,039 (236,193-278,038) | 255,534 (234,978-313,270) |
| scan | buffered | 200,000 | 9,261 (8,525-9,528) | 17,772 (15,867-18,251) | 139,826 (125,981-163,283) | 68,739 (57,861-72,399) | 9,764 (9,506-10,195) |
| ycsb-a | buffered | 200,000 | 81,896 (66,434-94,393) | 117,882 (102,840-123,776) | 37,425 (36,322-40,408) | 38,701 (35,751-40,433) | 141,674 (128,796-322,092) |
| ycsb-b | buffered | 200,000 | 69,410 (66,766-79,752) | 229,200 (196,994-289,163) | 238,663 (213,194-259,573) | 169,626 (149,724-184,307) | 293,954 (214,942-560,095) |
| ycsb-c | buffered | 200,000 | 43,490 (41,289-50,326) | 297,038 (279,380-379,296) | 584,205 (526,926-764,338) | 286,313 (226,472-297,049) | 356,011 (259,661-626,284) |
| ycsb-d | buffered | 200,000 | 112,688 (102,733-124,941) | 304,649 (265,249-352,860) | 274,796 (248,789-293,866) | 192,438 (157,652-232,151) | 313,437 (257,206-610,232) |
| ycsb-e | buffered | 200,000 | 13,999 (13,815-15,317) | 32,061 (29,358-33,281) | 157,527 (151,825-169,057) | 81,969 (78,422-100,731) | 19,662 (17,776-30,551) |
| ycsb-f | buffered | 200,000 | 65,684 (55,968-69,445) | 107,659 (99,662-111,670) | 40,280 (32,920-43,325) | 39,399 (32,031-43,384) | 134,341 (110,165-151,402) |
| readrandom | buffered | 2,000,000 | 36,735 (34,221-39,887) | 45,567 (39,506-46,508) | 257,514 (212,400-328,703) | 193,611 (182,521-210,946) | 163,130 (149,698-211,173) |
| fillseq | sync | 2,000 | 1,190 (951-1,250) | 1,221 (1,053-1,265) | 3,407 (2,885-3,665) | 589 (544-732) | 1,053 (862-1,108) |
| fillrandom | sync | 200,000 | 1,161 (980-1,211) | 1,157 (1,129-1,230) | 3,551 (2,924-3,748) | 676 (472-804) | 1,014 (889-1,100) |
| overwrite | sync | 200,000 | 1,147 (1,028-1,315) | 1,188 (1,030-1,222) | 3,064 (2,354-3,304) | 522 (494-657) | 1,070 (1,044-1,165) |
| ycsb-a | sync | 200,000 | 2,324 (1,821-2,601) | 2,263 (2,107-2,600) | 6,040 (5,716-7,717) | 1,083 (970-1,131) | 2,195 (2,112-2,320) |
| ycsb-f | sync | 200,000 | 1,844 (1,633-2,203) | 2,418 (1,944-2,583) | 6,196 (3,630-6,887) | 1,088 (977-1,337) | 2,106 (1,919-2,343) |

## p99 latency, us

| workload | durability | keys | ferritedb | fjall | lmdb | redb | sled |
|---|---|---|---|---|---|---|---|
| fillrandom | buffered | 200,000 | 61.7 | 39.5 | 241.2 | 108.5 | 119.7 |
| fillseq | buffered | 200,000 | 38.4 | 28.2 | 190.1 | 101.1 | 99.0 |
| overwrite | buffered | 200,000 | 61.1 | 30.4 | 124.9 | 137.3 | 97.3 |
| readrandom | buffered | 200,000 | 76.9 | 6.6 | 4.9 | 6.3 | 11.2 |
| scan | buffered | 200,000 | 280.1 | 171.4 | 19.5 | 33.5 | 262.7 |
| ycsb-a | buffered | 200,000 | 66.2 | 36.3 | 158.7 | 146.7 | 66.0 |
| ycsb-b | buffered | 200,000 | 82.2 | 62.8 | 170.6 | 196.0 | 43.7 |
| ycsb-c | buffered | 200,000 | 72.3 | 7.4 | 4.8 | 5.5 | 7.4 |
| ycsb-d | buffered | 200,000 | 64.3 | 63.2 | 215.4 | 134.9 | 48.4 |
| ycsb-e | buffered | 200,000 | 230.1 | 111.2 | 246.7 | 174.1 | 161.9 |
| ycsb-f | buffered | 200,000 | 96.3 | 40.9 | 135.7 | 129.2 | 75.0 |
| readrandom | buffered | 2,000,000 | 97.0 | 87.6 | 10.1 | 10.6 | 18.4 |
| fillseq | sync | 2,000 | 2,038.8 | 2,026.5 | 880.1 | 4,907.0 | 2,068.5 |
| fillrandom | sync | 200,000 | 2,142.2 | 1,883.1 | 827.9 | 3,477.5 | 2,162.7 |
| overwrite | sync | 200,000 | 2,129.9 | 1,995.8 | 751.1 | 4,808.7 | 2,207.7 |
| ycsb-a | sync | 200,000 | 2,353.2 | 1,611.8 | 794.1 | 4,755.5 | 2,079.7 |
| ycsb-f | sync | 200,000 | 2,447.4 | 1,802.2 | 843.3 | 4,423.7 | 1,842.2 |

## Disk usage, MiB

| workload | durability | keys | ferritedb | fjall | lmdb | redb | sled |
|---|---|---|---|---|---|---|---|
| fillrandom | buffered | 200,000 | 21.8 | 64.0 | 22.8 | 34.0 | 47.0 |
| fillseq | buffered | 200,000 | 21.9 | 64.0 | 25.4 | 34.0 | 67.3 |
| overwrite | buffered | 200,000 | 43.7 | 64.0 | 25.4 | 136.0 | 87.2 |
| readrandom | buffered | 200,000 | 21.9 | 64.0 | 25.4 | 34.0 | 67.0 |
| scan | buffered | 200,000 | 21.9 | 64.0 | 25.4 | 34.0 | 67.0 |
| ycsb-a | buffered | 200,000 | 32.8 | 64.0 | 25.4 | 136.0 | 82.1 |
| ycsb-b | buffered | 200,000 | 23.0 | 64.0 | 25.4 | 68.0 | 67.0 |
| ycsb-c | buffered | 200,000 | 21.9 | 64.0 | 25.4 | 34.0 | 67.0 |
| ycsb-d | buffered | 200,000 | 23.0 | 64.0 | 26.7 | 34.0 | 70.0 |
| ycsb-e | buffered | 200,000 | 23.0 | 64.0 | 26.7 | 34.0 | 68.0 |
| ycsb-f | buffered | 200,000 | 32.8 | 64.0 | 25.4 | 136.0 | 81.7 |
| readrandom | buffered | 2,000,000 | 219.3 | 269.8 | 253.7 | 272.0 | 655.8 |
| fillseq | sync | 2,000 | 0.2 | 64.0 | 0.3 | 0.4 | 1.1 |
| fillrandom | sync | 200,000 | 0.2 | 64.0 | 0.4 | 0.5 | 0.7 |
| overwrite | sync | 200,000 | 22.2 | 64.0 | 25.4 | 34.0 | 67.0 |
| ycsb-a | sync | 200,000 | 22.0 | 64.0 | 25.4 | 34.0 | 67.5 |
| ycsb-f | sync | 200,000 | 22.0 | 64.0 | 25.4 | 34.0 | 67.5 |
