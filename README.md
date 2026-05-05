# Distributed log system

A sample system using Pyro5 to simulate data replication with strong consistency.

Consistency is implemented based on rolling hash (using sha256)

Currently supports string logs, but could be easily adapted to support any type of data, the only change necessary would be to implement an adequate hash function
