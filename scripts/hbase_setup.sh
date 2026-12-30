#!/bin/bash
# Apache HBase Table Definition & Column Families
# Unit 2 & 4: HBase Schema Design

hbase shell <<EOF
create 'movies_catalog', 
  {NAME => 'info', VERSIONS => 1}, 
  {NAME => 'stats', VERSIONS => 3}, 
  {NAME => 'tags', VERSIONS => 10}

# Sample Put Commands:
put 'movies_catalog', '1', 'info:title', 'Toy Story (1995)'
put 'movies_catalog', '1', 'stats:avg_rating', '3.92'
put 'movies_catalog', '1', 'stats:review_count', '215'
put 'movies_catalog', '2', 'info:title', 'Jumanji (1995)'
put 'movies_catalog', '2', 'stats:avg_rating', '3.43'
put 'movies_catalog', '2', 'stats:review_count', '110'
put 'movies_catalog', '3', 'info:title', 'Grumpier Old Men (1995)'
put 'movies_catalog', '3', 'stats:avg_rating', '3.26'
put 'movies_catalog', '3', 'stats:review_count', '52'
EOF
