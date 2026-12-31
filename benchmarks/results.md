# desflow 1.13.0, 2026-12-31, 15 rounds for the statistics and 5 for the other rows

Darwin arm64, Python 3.12.13

Measured again on 2027-01-01, on new services with the same settings: the rows with Redis and with HTTP, after a correction in each of the two sinks, the shared split in Low-level, after a correction of its model, and the statistics at none, because another program had loaded the computer.

## Statistics: none

| Sink | SimPy + client | Low-level | Builder | YAML |
|---|---|---|---|---|
| none | 495,621 | 588,852 | 558,631 | 577,730 |

Seconds of each round, by the number of records:

- none, YAML, 1,125,333: 2.537 2.487 2.494 2.510 2.521 2.520 2.505 2.479 2.499 2.510 2.494 2.491 2.491 2.495 2.499
- none, Builder, 280,369: 1.067 1.057 1.052 1.031 1.048 1.051 1.015 1.054 1.052 1.051 1.024 1.041 1.059 1.047 1.051
- none, Low-level, 1,125,333: 2.495 2.488 2.479 2.487 2.504 2.466 2.451 2.460 2.479 2.427 2.468 2.472 2.514 2.461 2.447
- none, SimPy + client, 280,369: 0.584 0.580 0.582 0.567 0.574 0.581 0.582 0.584 0.577 0.566 0.574 0.576 0.593 0.577 0.573
- none, Low-level, 280,369: 1.018 1.019 1.032 1.037 1.016 1.017 1.020 1.011 1.035 1.022 1.007 1.017 0.992 1.012 1.030
- none, Builder, 1,125,333: 2.577 2.553 2.546 2.527 2.555 2.583 2.535 2.554 2.560 2.552 2.556 2.563 2.543 2.548 2.550
- none, SimPy + client, 1,125,333: 2.287 2.305 2.297 2.312 2.285 2.307 2.335 2.311 2.270 2.304 2.299 2.297 2.273 2.295 2.273
- none, YAML, 280,369: 1.037 1.023 1.037 1.026 1.041 1.030 1.032 1.024 1.024 1.026 1.037 1.017 1.038 1.048 1.027

## Statistics: minimal

| Sink | SimPy + client | Low-level | Builder | YAML |
|---|---|---|---|---|
| none | 498,726 | 484,723 | 460,423 | 474,236 |

Seconds of each round, by the number of records:

- none, Low-level, 1,125,333: 2.947 2.980 2.876 2.882 2.884 2.888 2.883 2.902 2.859 2.892 2.906 2.894 2.894 2.854 2.906
- none, YAML, 280,369: 1.155 1.166 1.136 1.146 1.146 1.141 1.145 1.130 1.131 1.156 1.151 1.125 1.155 1.154 1.129
- none, SimPy + client, 1,125,333: 2.256 2.283 2.258 2.266 2.260 2.255 2.258 2.256 2.261 2.261 2.270 2.252 2.259 2.255 2.252
- none, SimPy + client, 280,369: 0.562 0.579 0.581 0.572 0.576 0.573 0.576 0.570 0.561 0.575 0.579 0.579 0.569 0.571 0.558
- none, YAML, 1,125,333: 2.929 2.919 2.933 2.915 2.944 2.907 2.927 2.932 2.915 2.939 2.936 2.908 2.912 2.920 2.912
- none, Builder, 280,369: 1.165 1.141 1.155 1.152 1.156 1.167 1.143 1.126 1.146 1.156 1.145 1.145 1.159 1.154 1.146
- none, Low-level, 280,369: 1.128 1.130 1.111 1.141 1.145 1.130 1.145 1.141 1.142 1.128 1.117 1.140 1.127 1.123 1.127
- none, Builder, 1,125,333: 3.005 3.019 2.981 2.972 2.972 2.987 2.966 2.980 2.974 2.961 2.992 2.981 2.973 2.969 2.992

## Statistics: basic

| Sink | SimPy + client | Low-level | Builder | YAML |
|---|---|---|---|---|
| none | 492,514 | 351,157 | 339,881 | 346,274 |

Seconds of each round, by the number of records:

- none, Builder, 1,125,333: 3.950 3.867 3.841 3.853 3.869 3.854 3.874 3.852 3.899 3.863 3.864 3.868 3.921 3.859 3.885
- none, Low-level, 1,125,333: 3.792 3.729 3.788 3.762 3.789 3.780 3.857 3.806 3.743 3.768 3.789 3.785 3.752 3.777 3.748
- none, YAML, 280,369: 1.363 1.341 1.363 1.368 1.366 1.359 1.358 1.356 1.336 1.358 1.349 1.349 1.338 1.342 1.354
- none, YAML, 1,125,333: 3.815 3.814 3.819 3.810 3.825 3.776 3.798 3.798 3.850 3.814 3.811 3.829 3.816 3.825 3.790
- none, SimPy + client, 1,125,333: 2.297 2.303 2.305 2.340 2.285 2.320 2.288 2.327 2.293 2.288 2.342 2.285 2.291 2.289 2.298
- none, Low-level, 280,369: 1.329 1.353 1.348 1.339 1.336 1.336 1.343 1.340 1.342 1.322 1.335 1.336 1.323 1.358 1.333
- none, SimPy + client, 280,369: 0.583 0.583 0.590 0.569 0.584 0.578 0.590 0.585 0.586 0.581 0.579 0.582 0.583 0.577 0.576
- none, Builder, 280,369: 1.355 1.374 1.364 1.385 1.374 1.384 1.370 1.371 1.378 1.385 1.366 1.388 1.366 1.361 1.362

## Statistics: typical

| Sink | SimPy + client | Low-level | Builder | YAML |
|---|---|---|---|---|
| none | 498,148 | 313,360 | 310,897 | 315,007 |

Seconds of each round, by the number of records:

- none, Builder, 1,125,333: 4.197 4.261 4.208 4.186 4.197 4.192 4.200 4.154 4.180 4.216 4.264 4.543 4.496 4.562 4.499
- none, SimPy + client, 280,369: 0.580 0.580 0.588 0.575 0.589 0.565 0.578 0.580 0.579 0.580 0.584 0.609 0.621 0.620 0.618
- none, SimPy + client, 1,125,333: 2.261 2.265 2.282 2.276 2.325 2.289 2.272 2.281 2.278 2.286 2.276 2.478 2.510 2.480 2.482
- none, Low-level, 1,125,333: 4.150 4.162 4.165 4.120 4.152 4.154 4.135 4.148 4.129 4.173 4.372 4.504 4.444 4.566 4.447
- none, YAML, 280,369: 1.445 1.421 1.419 1.432 1.443 1.442 1.457 1.426 1.443 1.433 1.439 1.513 1.498 1.497 1.505
- none, Builder, 280,369: 1.437 1.444 1.444 1.440 1.438 1.436 1.436 1.455 1.455 1.447 1.436 1.527 1.535 1.527 1.507
- none, Low-level, 280,369: 1.458 1.454 1.437 1.467 1.423 1.445 1.437 1.424 1.436 1.429 1.432 1.506 1.499 1.508 1.526
- none, YAML, 1,125,333: 4.148 4.117 4.101 4.159 4.154 4.158 4.131 4.113 4.103 4.131 4.128 4.467 4.476 4.474 4.472

## Statistics: all

| Sink | SimPy + client | Low-level | Builder | YAML |
|---|---|---|---|---|
| none | 495,081 | 236,990 | 231,419 | 233,327 |

Seconds of each round, by the number of records:

- none, Low-level, 280,369: 1.742 1.737 1.750 1.746 1.753 1.743 1.645 1.652 1.648 1.627 1.659 1.662 1.696 1.678 1.686
- none, YAML, 1,125,333: 5.754 5.837 5.736 5.724 5.716 5.349 5.293 5.291 5.272 5.270 5.261 5.330 5.268 5.295 5.339
- none, Low-level, 1,125,333: 5.825 5.695 5.740 5.661 5.679 5.630 5.288 5.249 5.236 5.238 5.192 5.207 5.226 5.251 5.327
- none, Builder, 1,125,333: 5.874 5.819 5.838 5.838 5.812 5.414 5.371 5.330 5.312 5.349 5.332 5.314 5.329 5.393 5.385
- none, SimPy + client, 1,125,333: 2.499 2.476 2.499 2.484 2.477 2.321 2.282 2.280 2.319 2.313 2.293 2.271 2.308 2.309 2.303
- none, YAML, 280,369: 1.768 1.759 1.756 1.755 1.766 1.756 1.668 1.649 1.651 1.640 1.660 1.655 1.645 1.677 1.659
- none, SimPy + client, 280,369: 0.615 0.633 0.624 0.621 0.617 0.575 0.571 0.575 0.565 0.567 0.571 0.568 0.573 0.567 0.578
- none, Builder, 280,369: 1.789 1.770 1.771 1.799 1.777 1.686 1.670 1.670 1.691 1.675 1.675 1.660 1.662 1.686 1.688

## Kafka: without a Model

| Without a model | JSON | Avro |
|---|---|---|
| Python client | 603,368 | 212,698 |
| kafka-producer-perf-test | 876,152 | - |

Seconds of each round, for 1,125,333 and 4,492,384 records:

- Python client, Avro, 1,125,333: 6.124 6.048 5.967 6.050 5.991
- Python client, Avro, 4,492,384: 22.236 21.976 22.243 22.394 21.797
- Python client, JSON, 1,125,333: 2.604 2.602 2.502 2.481 2.522
- Python client, JSON, 4,492,384: 8.084 8.505 8.089 8.329 8.062
- kafka-producer-perf-test, JSON, 1,125,333: 3.563 2.622 2.554 2.634 2.518
- kafka-producer-perf-test, JSON, 4,492,384: 6.397 6.441 6.463 6.579 6.361

Bytes of a record, before and after the compression:

- Python client, JSON: 233, 34
- kafka-producer-perf-test, JSON: 233, 34
- Python client, Avro: 107, 25

## Kafka: One Run

| Sink | SimPy + client | Low-level | Builder | YAML |
|---|---|---|---|---|
| kafka | 417,796 | 488,496 | 465,468 | 467,843 |
| kafka-avro | 211,654 | 190,407 | 195,458 | 192,733 |

Seconds of each round, by the number of records:

- kafka, Builder, 4,492,384: 10.654 10.485 10.525 10.617 10.660
- kafka, SimPy + client, 4,492,384: 10.992 10.963 10.943 11.131 11.073
- kafka, Low-level, 1,125,333: 3.322 3.316 3.200 3.413 3.330
- kafka, YAML, 1,125,333: 3.224 3.160 3.297 3.269 3.213
- kafka, SimPy + client, 1,125,333: 2.884 2.903 2.895 2.894 2.939
- kafka, Builder, 1,125,333: 3.385 3.325 3.281 3.302 3.251
- kafka, YAML, 4,492,384: 10.357 10.460 10.452 10.516 10.414
- kafka, Low-level, 4,492,384: 10.261 10.093 10.136 10.242 10.099
- kafka-avro, Low-level, 1,125,333: 6.988 7.058 6.990 6.833 6.783
- kafka-avro, Builder, 4,492,384: 24.347 24.551 24.582 24.150 24.702
- kafka-avro, Builder, 1,125,333: 7.046 6.923 7.024 7.111 6.959
- kafka-avro, Low-level, 4,492,384: 24.474 24.466 24.477 24.656 24.487
- kafka-avro, YAML, 1,125,333: 7.019 6.916 6.827 7.002 6.893
- kafka-avro, SimPy + client, 4,492,384: 21.842 21.945 21.733 22.034 21.863
- kafka-avro, YAML, 4,492,384: 24.297 24.376 24.601 24.443 24.527
- kafka-avro, SimPy + client, 1,125,333: 5.932 5.884 5.857 5.825 5.877

## Kafka: Split

| Split | Records a second |
|---|---|
| nothing shared, JSON, 4 runs | 1,332,936 |
| nothing shared, JSON, 8 runs | 2,184,926 |
| nothing shared, Avro, 4 runs | 658,575 |
| nothing shared, Avro, 8 runs | 1,159,608 |
| shared, YAML, 1 run | 297,597 |
| shared, YAML, 4 runs | 842,850 |
| shared, YAML, 8 runs | 1,166,748 |
| shared, Builder, 4 runs | 822,105 |
| shared, Builder, 8 runs | 1,137,417 |
| shared, Low-level, 4 runs | 879,008 |
| shared, Low-level, 8 runs | 1,206,039 |
| shared, YAML, 4 runs, window 1 min | 372,830 |
| shared, YAML, 8 runs, window 1 min | 260,052 |
| shared, YAML, 4 runs, window 10 min | 744,964 |
| shared, YAML, 8 runs, window 10 min | 829,259 |
| shared, YAML, 4 runs, window 1 day | 855,912 |
| shared, YAML, 8 runs, window 1 day | 1,160,579 |
| shared, YAML, 4 runs, through Redis | 766,413 |
| shared, YAML, 8 runs, through Redis | 801,966 |

Seconds of each round, by the number of records:

- nothing shared, JSON, 4 runs, 1,123,864: 2.71 2.66 2.68 2.67 2.69
- nothing shared, JSON, 4 runs, 4,494,412: 5.22 5.33 5.34 5.20 5.19
- nothing shared, JSON, 8 runs, 1,124,131: 2.59 2.59 2.56 2.59 2.56
- nothing shared, JSON, 8 runs, 4,494,082: 4.10 4.12 4.18 4.20 4.18
- nothing shared, Avro, 4 runs, 1,123,864: 3.58 3.56 3.54 3.56 3.60
- nothing shared, Avro, 4 runs, 4,494,412: 9.08 8.83 8.65 8.89 8.69
- nothing shared, Avro, 8 runs, 1,124,131: 3.01 2.95 2.96 2.96 2.91
- nothing shared, Avro, 8 runs, 4,494,082: 6.06 5.82 6.18 5.95 6.13
- shared, YAML, 1 run, 1,123,907: 6.32 6.31 6.35 6.33 6.36
- shared, YAML, 1 run, 4,492,060: 17.77 17.73 17.75 17.63 17.74
- shared, YAML, 4 runs, 1,123,892: 3.20 3.31 3.14 3.18 3.14
- shared, YAML, 4 runs, 4,492,045: 7.46 7.22 7.26 7.13 7.16
- shared, YAML, 8 runs, 1,123,858: 3.06 3.02 2.96 2.96 2.98
- shared, YAML, 8 runs, 4,492,011: 6.14 5.97 5.98 6.08 5.84
- shared, Builder, 4 runs, 1,123,892: 3.18 3.09 3.21 3.16 3.16
- shared, Builder, 4 runs, 4,492,045: 7.67 7.37 7.18 7.33 7.30
- shared, Builder, 8 runs, 1,123,858: 3.01 3.03 2.98 3.00 2.99
- shared, Builder, 8 runs, 4,492,011: 6.23 6.12 6.08 6.00 5.94
- shared, Low-level, 4 runs, 1,124,593: 3.10 3.25 3.24 3.29 3.19
- shared, Low-level, 4 runs, 4,492,067: 6.93 7.42 7.42 7.53 7.22
- shared, Low-level, 8 runs, 1,123,399: 2.91 2.98 2.98 3.00 2.99
- shared, Low-level, 8 runs, 4,491,603: 5.70 5.86 6.02 5.89 5.89
- shared, YAML, 4 runs, window 1 min, 1,123,892: 5.01 4.89 4.83 4.90 4.80
- shared, YAML, 4 runs, window 1 min, 4,492,045: 14.05 13.92 15.31 13.87 13.83
- shared, YAML, 8 runs, window 1 min, 1,123,880: 6.05 6.27 5.99 6.09 6.09
- shared, YAML, 8 runs, window 1 min, 4,492,033: 19.76 19.31 19.02 19.05 18.94
- shared, YAML, 4 runs, window 10 min, 1,123,892: 3.46 3.45 3.37 3.37 3.39
- shared, YAML, 4 runs, window 10 min, 4,492,045: 8.03 7.89 8.10 7.93 7.98
- shared, YAML, 8 runs, window 10 min, 1,123,858: 3.30 3.33 3.28 3.31 3.30
- shared, YAML, 8 runs, window 10 min, 4,492,011: 7.63 7.48 7.39 7.40 7.34
- shared, YAML, 4 runs, window 1 day, 1,123,892: 3.14 3.04 3.08 3.09 3.08
- shared, YAML, 4 runs, window 1 day, 4,492,045: 7.17 7.12 7.12 7.10 6.97
- shared, YAML, 8 runs, window 1 day, 1,123,858: 2.92 2.90 2.93 2.87 2.91
- shared, YAML, 8 runs, window 1 day, 4,492,011: 5.78 5.98 5.77 5.81 5.79
- shared, YAML, 4 runs, through Redis, 1,123,892: 3.29 3.26 3.23 3.25 3.18
- shared, YAML, 4 runs, through Redis, 4,492,045: 8.44 8.15 8.06 7.57 8.11
- shared, YAML, 8 runs, through Redis, 1,123,858: 3.10 3.07 3.06 3.05 3.11
- shared, YAML, 8 runs, through Redis, 4,492,011: 7.41 7.25 7.47 7.35 7.33

## Other Sinks

| Sink | SimPy + client | Low-level | Builder | YAML |
|---|---|---|---|---|
| postgres | 410,981 | 436,198 | 406,182 | 424,494 |
| redis | 405,832 | 428,001 | 417,671 | 421,715 |
| http | 265,858 | 345,096 | 332,248 | 339,106 |
| http-single | 2,888 | 3,079 | 3,074 | 3,033 |
| iceberg | 294,574 | 326,715 | 321,687 | 325,798 |
| parquet | 362,587 | 404,020 | 392,997 | 394,216 |
| jsonl | 323,015 | 364,191 | 357,476 | 359,403 |
| console | 416,343 | 495,814 | 477,450 | 489,070 |
| none | 491,487 | 569,657 | 558,631 | 571,604 |
| kafka-protobuf | - | 352,951 | 366,016 | 366,770 |
| kafka-json-schema | - | 358,150 | 361,123 | 371,463 |
| otlp | - | - | 53,265 | 49,378 |
| kafka+postgres | 340,455 | 326,020 | 307,372 | 307,982 |
| kafka+parquet | 305,851 | 330,396 | 317,143 | 309,740 |
| postgres+redis+jsonl | 252,106 | 260,144 | 242,767 | 243,649 |
| kafka+postgres+redis+http+parquet | 170,462 | 189,994 | 177,416 | 180,355 |

Seconds of each round, by the number of records:

- postgres, YAML, 4,492,384: 15.518 11.168 11.346 11.379 11.313
- postgres, Builder, 4,492,384: 15.511 14.591 14.832 11.475 14.774
- postgres, Low-level, 1,125,333: 3.207 3.177 3.201 3.245 3.227
- postgres, Low-level, 4,492,384: 10.896 10.909 10.936 11.049 11.505
- postgres, Builder, 1,125,333: 3.279 3.185 3.315 3.335 3.349
- postgres, SimPy + client, 4,492,384: 14.116 10.929 11.045 11.059 11.214
- postgres, YAML, 1,125,333: 3.302 3.236 3.284 3.250 3.276
- postgres, SimPy + client, 1,125,333: 2.755 2.736 3.000 2.772 2.837
- redis, YAML, 1,125,333: 3.282 3.217 3.243 3.221 3.225
- redis, SimPy + client, 1,125,333: 2.816 2.803 2.807 2.802 2.797
- redis, Low-level, 1,125,333: 3.146 3.101 3.126 3.152 3.162
- redis, YAML, 4,492,384: 11.202 11.201 11.231 11.342 11.303
- redis, Builder, 1,125,333: 3.274 3.260 3.286 3.250 3.249
- redis, Low-level, 4,492,384: 10.968 11.091 11.056 11.036 11.065
- redis, SimPy + client, 4,492,384: 11.103 11.094 11.290 11.146 11.338
- redis, Builder, 4,492,384: 11.310 11.410 11.427 11.470 11.395
- http, Builder, 1,125,333: 3.709 3.669 3.696 3.708 3.676
- http, Low-level, 1,125,333: 3.510 3.570 3.573 3.574 3.584
- http, YAML, 1,125,333: 3.644 3.640 3.640 3.660 3.649
- http, SimPy + client, 1,125,333: 3.964 3.924 3.938 3.942 3.951
- http, Low-level, 4,492,384: 13.267 13.419 13.397 13.362 13.545
- http, Builder, 4,492,384: 13.804 13.850 13.889 13.911 13.883
- http, SimPy + client, 4,492,384: 16.589 16.620 16.695 16.637 16.681
- http, YAML, 4,492,384: 13.569 13.666 13.586 13.638 13.756
- http-single, SimPy + client, 2,619: 0.918 0.924 1.107 0.923 1.109
- http-single, Builder, 2,619: 1.327 1.321 1.324 1.322 1.341
- http-single, Low-level, 11,538: 4.224 4.216 4.224 4.256 4.244
- http-single, YAML, 11,538: 4.229 4.220 4.238 4.210 4.236
- http-single, Builder, 11,538: 4.233 4.223 4.236 4.252 4.237
- http-single, SimPy + client, 11,538: 4.058 4.016 4.088 4.006 4.060
- http-single, YAML, 2,619: 1.322 1.328 1.315 1.270 1.336
- http-single, Low-level, 2,619: 1.334 1.350 1.319 1.330 1.342
- iceberg, Low-level, 1,125,333: 4.628 3.611 3.569 3.597 3.551
- iceberg, YAML, 4,492,384: 14.368 13.989 14.100 14.181 14.487
- iceberg, Builder, 4,492,384: 14.307 14.289 14.161 14.247 14.275
- iceberg, YAML, 1,125,333: 3.661 3.671 3.690 3.654 3.747
- iceberg, SimPy + client, 4,492,384: 14.928 14.994 15.073 15.190 15.126
- iceberg, Low-level, 4,492,384: 13.857 13.910 13.873 14.108 13.968
- iceberg, SimPy + client, 1,125,333: 3.536 3.567 3.498 3.501 3.590
- iceberg, Builder, 1,125,333: 3.712 3.694 3.744 3.733 3.726
- parquet, Low-level, 4,492,384: 12.134 11.724 11.622 11.613 11.641
- parquet, SimPy + client, 4,492,384: 13.237 12.784 12.387 12.409 12.407
- parquet, YAML, 4,492,384: 12.393 11.924 11.970 11.861 11.916
- parquet, SimPy + client, 1,125,333: 3.276 3.111 3.120 3.101 3.125
- parquet, YAML, 1,125,333: 3.480 3.363 3.377 3.324 3.320
- parquet, Builder, 1,125,333: 3.454 3.377 3.392 3.345 3.360
- parquet, Builder, 4,492,384: 12.141 12.125 12.043 12.051 11.913
- parquet, Low-level, 1,125,333: 3.314 3.329 3.285 3.279 3.317
- jsonl, Builder, 1,125,333: 3.486 3.375 3.463 3.393 3.448
- jsonl, Low-level, 1,125,333: 3.360 3.236 3.403 3.304 3.350
- jsonl, SimPy + client, 1,125,333: 3.254 3.236 3.284 3.244 3.285
- jsonl, Low-level, 4,492,384: 12.481 12.524 12.592 12.560 12.503
- jsonl, YAML, 4,492,384: 12.813 12.714 12.853 12.792 12.831
- jsonl, Builder, 4,492,384: 12.993 12.794 13.256 12.892 12.982
- jsonl, YAML, 1,125,333: 3.381 3.411 3.362 3.345 3.361
- jsonl, SimPy + client, 4,492,384: 13.920 13.660 13.848 13.716 13.726
- console, Low-level, 1,125,333: 2.840 2.790 2.814 2.827 2.795
- console, Builder, 4,492,384: 10.062 10.110 9.916 9.909 9.971
- console, YAML, 4,492,384: 9.797 10.033 9.736 9.723 9.818
- console, Builder, 1,125,333: 2.892 2.896 2.865 2.903 2.857
- console, YAML, 1,125,333: 2.838 2.842 2.857 2.870 2.877
- console, Low-level, 4,492,384: 9.615 9.581 9.795 9.601 9.633
- console, SimPy + client, 4,492,384: 10.752 10.718 10.900 10.784 10.739
- console, SimPy + client, 1,125,333: 2.712 2.647 2.710 2.631 2.647
- none, YAML, 1,125,333: 2.579 2.595 2.563 2.614 2.525
- none, Builder, 280,369: 1.055 1.048 1.053 1.054 1.063
- none, Low-level, 280,369: 1.028 1.035 1.042 1.033 1.037
- none, SimPy + client, 280,369: 0.570 0.584 0.577 0.576 0.569
- none, Low-level, 1,125,333: 2.520 2.570 2.525 2.511 2.520
- none, SimPy + client, 1,125,333: 2.295 2.313 2.289 2.321 2.303
- none, Builder, 1,125,333: 2.584 2.569 2.568 2.601 2.561
- none, YAML, 280,369: 1.052 1.048 1.047 1.048 1.047
- kafka-protobuf, YAML, 4,492,384: 14.242 14.401 13.824 13.962 13.757
- kafka-protobuf, Low-level, 4,492,384: 14.035 14.008 13.701 14.102 14.111
- kafka-protobuf, Low-level, 1,125,333: 4.311 4.624 4.616 4.161 4.772
- kafka-protobuf, YAML, 1,125,333: 4.962 4.945 4.576 4.707 4.607
- kafka-protobuf, Builder, 1,125,333: 4.630 4.583 4.699 4.647 4.504
- kafka-protobuf, Builder, 4,492,384: 13.704 13.733 13.739 14.482 13.732
- kafka-json-schema, YAML, 1,125,333: 4.676 4.860 4.634 4.688 4.425
- kafka-json-schema, Builder, 1,125,333: 4.653 4.727 4.446 4.255 4.642
- kafka-json-schema, Low-level, 4,492,384: 14.004 14.002 13.594 14.127 13.928
- kafka-json-schema, YAML, 4,492,384: 14.416 13.980 13.919 13.490 13.987
- kafka-json-schema, Low-level, 1,125,333: 4.840 4.671 4.843 4.834 4.193
- kafka-json-schema, Builder, 4,492,384: 13.579 13.923 14.082 13.888 14.338
- otlp, Builder, 280,369: 5.929 5.926 5.955 5.601 5.621
- otlp, Builder, 1,125,333: 22.857 22.932 22.061 21.603 21.465
- otlp, YAML, 1,125,333: 24.653 24.420 23.148 23.234 23.092
- otlp, YAML, 280,369: 6.349 6.361 6.354 6.004 5.979
- kafka+postgres, Builder, 1,125,333: 4.283 6.126 4.279 4.284 4.303
- kafka+postgres, Low-level, 1,125,333: 4.023 4.215 4.122 4.051 4.068
- kafka+postgres, YAML, 4,492,384: 15.360 15.157 15.350 15.486 15.284
- kafka+postgres, YAML, 1,125,333: 4.224 4.244 4.361 5.955 4.290
- kafka+postgres, Low-level, 4,492,384: 14.596 14.350 14.451 14.483 14.578
- kafka+postgres, SimPy + client, 4,492,384: 13.358 13.366 13.263 17.593 13.372
- kafka+postgres, SimPy + client, 1,125,333: 3.373 3.386 3.397 3.423 3.385
- kafka+postgres, Builder, 4,492,384: 15.398 15.281 15.233 15.284 15.473
- kafka+parquet, YAML, 4,492,384: 15.129 15.125 15.120 15.102 15.063
- kafka+parquet, SimPy + client, 4,492,384: 14.857 14.881 14.904 14.778 14.781
- kafka+parquet, Low-level, 1,125,333: 4.044 4.192 4.170 4.192 4.156
- kafka+parquet, SimPy + client, 1,125,333: 3.845 3.820 3.823 3.833 3.769
- kafka+parquet, Low-level, 4,492,384: 14.300 14.235 14.292 14.298 14.383
- kafka+parquet, Builder, 1,125,333: 4.393 4.309 4.316 4.317 4.326
- kafka+parquet, Builder, 4,492,384: 15.199 15.144 14.972 15.057 14.926
- kafka+parquet, YAML, 1,125,333: 4.332 4.216 4.193 4.367 4.411
- postgres+redis+jsonl, YAML, 1,125,333: 4.896 4.829 9.024 4.873 4.987
- postgres+redis+jsonl, Builder, 4,492,384: 18.732 18.851 18.922 18.866 18.958
- postgres+redis+jsonl, YAML, 4,492,384: 18.648 18.824 18.936 18.929 18.956
- postgres+redis+jsonl, SimPy + client, 1,125,333: 5.553 5.510 5.481 5.529 5.576
- postgres+redis+jsonl, Builder, 1,125,333: 4.895 4.894 4.949 4.869 4.862
- postgres+redis+jsonl, Low-level, 1,125,333: 4.736 4.796 4.813 4.807 4.853
- postgres+redis+jsonl, SimPy + client, 4,492,384: 18.983 19.166 18.836 18.886 19.998
- postgres+redis+jsonl, Low-level, 4,492,384: 18.845 17.679 18.043 18.048 18.133
- kafka+postgres+redis+http+parquet, SimPy + client, 4,492,384: 25.873 25.946 25.915 25.946 25.895
- kafka+postgres+redis+http+parquet, Builder, 4,492,384: 29.628 25.695 29.836 25.709 25.645
- kafka+postgres+redis+http+parquet, YAML, 4,492,384: 25.634 25.400 25.755 25.630 25.782
- kafka+postgres+redis+http+parquet, Low-level, 1,125,333: 6.457 6.489 6.505 6.518 6.533
- kafka+postgres+redis+http+parquet, Low-level, 4,492,384: 24.508 24.179 24.485 24.616 24.496
- kafka+postgres+redis+http+parquet, Builder, 1,125,333: 6.667 6.751 6.742 6.736 6.874
- kafka+postgres+redis+http+parquet, SimPy + client, 1,125,333: 6.122 6.120 6.161 6.173 6.179
- kafka+postgres+redis+http+parquet, YAML, 1,125,333: 6.809 6.790 6.753 6.731 6.769
