## WordCount

All runs (median):

| input | workers | Go (s, runs) | PySpark (s, runs) | PySpark / Go |
| --- | --- | --- | --- | --- |
| weak-1 | 1 | 46.2 (4) | 46.8 (4) | 1.01 |
| weak-2 | 2 | 45.3 (4) | 45.2 (4) | 1.00 |
| weak-3 | 1 | 133.5 (4) | 133.6 (4) | 1.00 |
| weak-3 | 2 | 70.0 (4) | 70.4 (4) | 1.00 |
| weak-3 | 3 | 48.6 (4) | 48.9 (4) | 1.01 |

Strong scaling (weak-3):

| workers | Go (s) | speedup | efficiency | PySpark (s) | speedup | efficiency |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 133.5 | 1.00 | 1.00 | 133.6 | 1.00 | 1.00 |
| 2 | 70.0 | 1.91 | 0.95 | 70.4 | 1.90 | 0.95 |
| 3 | 48.6 | 2.75 | 0.92 | 48.9 | 2.73 | 0.91 |

Weak scaling (weak-n on n workers):

| workers | input | Go (s) | efficiency | PySpark (s) | efficiency |
| --- | --- | --- | --- | --- | --- |
| 1 | weak-1 | 46.2 | 1.00 | 46.8 | 1.00 |
| 2 | weak-2 | 45.3 | 1.02 | 45.2 | 1.04 |
| 3 | weak-3 | 48.6 | 0.95 | 48.9 | 0.96 |

## Inverted Index

All runs (median):

| input | workers | Go (s, runs) | PySpark (s, runs) | PySpark / Go |
| --- | --- | --- | --- | --- |
| weak-1 | 1 | 152.4 (4) | 153.9 (4) | 1.01 |
| weak-2 | 2 | 156.0 (4) | 155.8 (4) | 1.00 |
| weak-3 | 1 | 446.2 (4) | 445.2 (4) | 1.00 |
| weak-3 | 2 | 233.5 (4) | 235.5 (4) | 1.01 |
| weak-3 | 3 | 160.9 (4) | 161.3 (4) | 1.00 |

Strong scaling (weak-3):

| workers | Go (s) | speedup | efficiency | PySpark (s) | speedup | efficiency |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 446.2 | 1.00 | 1.00 | 445.2 | 1.00 | 1.00 |
| 2 | 233.5 | 1.91 | 0.96 | 235.5 | 1.89 | 0.95 |
| 3 | 160.9 | 2.77 | 0.92 | 161.3 | 2.76 | 0.92 |

Weak scaling (weak-n on n workers):

| workers | input | Go (s) | efficiency | PySpark (s) | efficiency |
| --- | --- | --- | --- | --- | --- |
| 1 | weak-1 | 152.4 | 1.00 | 153.9 | 1.00 |
| 2 | weak-2 | 156.0 | 0.98 | 155.8 | 0.99 |
| 3 | weak-3 | 160.9 | 0.95 | 161.3 | 0.95 |

