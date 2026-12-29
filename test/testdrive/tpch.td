# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

$ set-arg-default single-replica-cluster=quickstart
$ set-arg-default multi-worker-replica-size=scale=1,workers=4

# Test the cardinality of TPCH tables. For tables that have a random
# cardinality, don't depend on exact count that could change if the rng
# implementation changes, just check that it's within the spec range.

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET enable_create_table_from_source = false

! CREATE SOURCE gen
  IN CLUSTER ${arg.single-replica-cluster}
  FROM LOAD GENERATOR TPCH (SCALE FACTOR 0)
contains: multi-output sources require a FOR TABLES (..) or FOR ALL TABLES statement

$ postgres-execute connection=postgres://mz_system:materialize@${testdrive.materialize-internal-sql-addr}
ALTER SYSTEM SET enable_create_table_from_source = true

! CREATE SOURCE gen
  IN CLUSTER ${arg.single-replica-cluster}
  FROM LOAD GENERATOR TPCH (SCALE FACTOR 9223372036854775807)
contains: unsupported scale factor 9223372036854776000

! CREATE SOURCE gen
  IN CLUSTER ${arg.single-replica-cluster}
  FROM LOAD GENERATOR TPCH (SCALE FACTOR -1)
contains: unsupported scale factor -1

> BEGIN
> CREATE SOURCE gen
  IN CLUSTER ${arg.single-replica-cluster}
  FROM LOAD GENERATOR TPCH (SCALE FACTOR .01, UP TO 100)

> CREATE TABLE customer FROM SOURCE gen (REFERENCE customer);
> CREATE TABLE lineitem FROM SOURCE gen (REFERENCE lineitem);
> CREATE TABLE nation FROM SOURCE gen (REFERENCE nation);
> CREATE TABLE orders FROM SOURCE gen (REFERENCE orders);
> CREATE TABLE part FROM SOURCE gen (REFERENCE part);
> CREATE TABLE partsupp FROM SOURCE gen (REFERENCE partsupp);
> CREATE TABLE region FROM SOURCE gen (REFERENCE region);
> CREATE TABLE supplier FROM SOURCE gen (REFERENCE supplier);
> COMMIT

> SHOW SOURCES
name           type            cluster                          comment
-----------------------------------------------------------------------
 gen           load-generator  ${arg.single-replica-cluster}    ""

> SHOW TABLES
name           comment
------------------------
 customer      ""
 lineitem      ""
 nation        ""
 orders        ""
 part          ""
 partsupp      ""
 region        ""
 supplier      ""

# SF * 150,000
> SELECT count(*) FROM customer
1500

# For each row in the ORDERS table, a random number of rows within [1 .. 7] in the LINEITEM table
> SELECT count(*) >= 15000 AND count(*) <= 15000 * 7 FROM lineitem
true

# 25 rows in the NATION table
> SELECT count(*) FROM nation
25

# For each row in the CUSTOMER table, ten rows in the ORDERS table
> SELECT count(*) FROM orders
15000

# o_totalprice is declared numeric(39,2), so generated values must not carry
# more than two fractional digits.
> SELECT count(*) FROM orders WHERE o_totalprice != round(o_totalprice, 2)
0

# SF * 200,000
> SELECT count(*) FROM part
2000

# For each row in the PART table, four rows in PartSupp table
> SELECT count(*) FROM partsupp
8000

# 5 rows in the REGION table
> SELECT count(*) FROM region
5

# SF * 10,000
> SELECT count(*) FROM supplier
100

# Partsupp and lineitem reference suppliers 1 to 100.
> SELECT min(s_suppkey), max(s_suppkey) FROM supplier
1 100

> SELECT count(*) FROM partsupp LEFT JOIN supplier ON s_suppkey = ps_suppkey WHERE s_suppkey IS NULL
0

# (ps_partkey, ps_suppkey) is declared a key, so duplicates made plans that
# rely on it return wrong results or errors.
> SELECT ps_suppkey FROM partsupp WHERE ps_partkey = 1035
6
36
41
71

# Grouping by the declared key would let the optimizer assume each count is 1.
> SELECT count(*) FROM (
    SELECT ps_partkey FROM partsupp
    GROUP BY ps_partkey
    HAVING count(*) <> 4 OR count(DISTINCT ps_suppkey) <> 4)
0

> SELECT count(*) > 0, count(*) FILTER (WHERE ps_partkey IS NULL)
  FROM lineitem LEFT JOIN partsupp ON ps_partkey = l_partkey AND ps_suppkey = l_suppkey
true 0

# With few suppliers the TPC-H formula repeats suppliers within a part. With 10
# suppliers it gives part 31 suppliers 2, 7, 2, 7.
> CREATE SOURCE gen_small
  IN CLUSTER ${arg.single-replica-cluster}
  FROM LOAD GENERATOR TPCH (SCALE FACTOR .001, UP TO 100)
> CREATE TABLE lineitem_small FROM SOURCE gen_small (REFERENCE lineitem);
> CREATE TABLE partsupp_small FROM SOURCE gen_small (REFERENCE partsupp);

> SELECT ps_suppkey FROM partsupp_small WHERE ps_partkey = 31
2
3
7
8

> SELECT count(*) FROM (
    SELECT ps_partkey FROM partsupp_small
    GROUP BY ps_partkey
    HAVING count(*) <> 4 OR count(DISTINCT ps_suppkey) <> 4)
0

> SELECT count(*) > 0, count(*) FILTER (WHERE ps_partkey IS NULL)
  FROM lineitem_small LEFT JOIN partsupp_small ON ps_partkey = l_partkey AND ps_suppkey = l_suppkey
true 0

# With 3 suppliers each of the 70 parts has all of them.
> CREATE SOURCE gen_tiny
  IN CLUSTER ${arg.single-replica-cluster}
  FROM LOAD GENERATOR TPCH (SCALE FACTOR .00035, UP TO 100)
> CREATE TABLE partsupp_tiny FROM SOURCE gen_tiny (REFERENCE partsupp);

> SELECT ps_suppkey, count(*), count(DISTINCT ps_partkey) FROM partsupp_tiny GROUP BY ps_suppkey
1 70 70
2 70 70
3 70 70

> DROP SOURCE gen_small CASCADE
> DROP SOURCE gen_tiny CASCADE

##################
# Output testing #
##################

# It would be better to do the output testing in an slt for easier rewrites, but that is currently not possible, see
# https://materializeinc.slack.com/archives/C01LKF361MZ/p1666634493207499?thread_ts=1666621743.361779&cid=C01LKF361MZ

# Copied the queries from misc/python/materialize/optbench/workload/tpch.sql

> CREATE VIEW revenue (supplier_no, total_revenue) AS
  SELECT
      l_suppkey,
      sum(l_extendedprice * (1 - l_discount))
  FROM
      lineitem
  WHERE
      l_shipdate >= DATE '1996-01-01'
      AND l_shipdate < DATE '1996-01-01' + INTERVAL '3' month
  GROUP BY
      l_suppkey;

################################################
# Without indexes
################################################

# Query 01
> SELECT
    l_returnflag,
    l_linestatus,
    sum(l_quantity) AS sum_qty,
    sum(l_extendedprice) AS sum_base_price,
    sum(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
    sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
    avg(l_quantity) AS avg_qty,
    avg(l_extendedprice) AS avg_price,
    avg(l_discount) AS avg_disc,
    count(*) AS count_order
  FROM
    lineitem
  WHERE
    l_shipdate <= DATE '1998-12-01' - INTERVAL '60' day
  GROUP BY
    l_returnflag,
    l_linestatus
  ORDER BY
    l_returnflag,
    l_linestatus;
4 values hashing to 87d2cbecfc8cdcd9c9614dfb7e6d236f

# Query 02
> SELECT
    s_acctbal,
    s_name,
    n_name,
    p_partkey,
    p_mfgr,
    s_address,
    s_phone,
    s_comment
  FROM
    part, supplier, partsupp, nation, region
  WHERE
    p_partkey = ps_partkey
    AND s_suppkey = ps_suppkey
    AND p_size = CAST (15 AS smallint)
    AND p_type LIKE '%BRASS'
    AND s_nationkey = n_nationkey
    AND n_regionkey = r_regionkey
    AND r_name = 'EUROPE'
    AND ps_supplycost
        = (
                SELECT
                    min(ps_supplycost)
                FROM
                    partsupp, supplier, nation, region
                WHERE
                    p_partkey = ps_partkey
                    AND s_suppkey = ps_suppkey
                    AND s_nationkey = n_nationkey
                    AND n_regionkey = r_regionkey
                    AND r_name = 'EUROPE'
            )
  ORDER BY
    s_acctbal DESC, n_name, s_name, p_partkey;
5 values hashing to b3bd5f8adc1fa57a7453200db018440e

# Query 03
> SELECT
      l_orderkey,
      sum(l_extendedprice * (1 - l_discount)) AS revenue,
      o_orderdate,
      o_shippriority
  FROM
      customer,
      orders,
      lineitem
  WHERE
      c_mktsegment = 'BUILDING'
      AND c_custkey = o_custkey
      AND l_orderkey = o_orderkey
      AND o_orderdate < DATE '1995-03-15'
      AND l_shipdate > DATE '1995-03-15'
  GROUP BY
      l_orderkey,
      o_orderdate,
      o_shippriority
  ORDER BY
      revenue DESC,
      o_orderdate;
127 values hashing to 637be0ff3f50cd612b004a69958bfccb

# Query 04
> SELECT
      o_orderpriority,
      count(*) AS order_count
  FROM
      orders
  WHERE
      o_orderdate >= DATE '1993-07-01'
      AND o_orderdate < DATE '1993-07-01' + INTERVAL '3' month
      AND EXISTS (
          SELECT
              *
          FROM
              lineitem
          WHERE
              l_orderkey = o_orderkey
              AND l_commitdate < l_receiptdate
      )
  GROUP BY
      o_orderpriority
  ORDER BY
      o_orderpriority;
4 values hashing to 320decef503bc240bc73101fc659a1db

# Query 05
> SELECT
      n_name,
      sum(l_extendedprice * (1 - l_discount)) AS revenue
  FROM
      customer,
      orders,
      lineitem,
      supplier,
      nation,
      region
  WHERE
      c_custkey = o_custkey
      AND l_orderkey = o_orderkey
      AND l_suppkey = s_suppkey
      AND c_nationkey = s_nationkey
      AND s_nationkey = n_nationkey
      AND n_regionkey = r_regionkey
      AND r_name = 'ASIA'
      AND o_orderdate >= DATE '1994-01-01'
      AND o_orderdate < DATE '1995-01-01'
  GROUP BY
      n_name
  ORDER BY
      revenue DESC;
5 values hashing to dca91bd79c6ed3add8824f2b5a8d03f7

# Query 06
> SELECT
      sum(l_extendedprice * l_discount) AS revenue
  FROM
      lineitem
  WHERE
      l_quantity < 24
      AND l_shipdate >= DATE '1994-01-01'
      AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' year
      AND l_discount BETWEEN 0.06 - 0.01 AND 0.07;
1 values hashing to d9c979f1eed5940788ff3653321acac4

# Query 07
> SELECT
      supp_nation,
      cust_nation,
      l_year,
      sum(volume) AS revenue
  FROM
      (
          SELECT
              n1.n_name AS supp_nation,
              n2.n_name AS cust_nation,
              extract(year FROM l_shipdate) AS l_year,
              l_extendedprice * (1 - l_discount) AS volume
          FROM
              supplier,
              lineitem,
              orders,
              customer,
              nation n1,
              nation n2
          WHERE
              s_suppkey = l_suppkey
              AND o_orderkey = l_orderkey
              AND c_custkey = o_custkey
              AND s_nationkey = n1.n_nationkey
              AND c_nationkey = n2.n_nationkey
              AND (
                  (n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY')
                  or (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')
              )
              AND l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
      ) AS shipping
  GROUP BY
      supp_nation,
      cust_nation,
      l_year
  ORDER BY
      supp_nation,
      cust_nation,
      l_year;
4 values hashing to dbb58f987a054228f1586249b2721a0a

# Query 08
> SELECT
      o_year,
      sum(case
          when nation = 'BRAZIL' then volume
          else 0
      end) / sum(volume) AS mkt_share
  FROM
      (
          SELECT
              extract(year FROM o_orderdate) AS o_year,
              l_extendedprice * (1 - l_discount) AS volume,
              n2.n_name AS nation
          FROM
              part,
              supplier,
              lineitem,
              orders,
              customer,
              nation n1,
              nation n2,
              region
          WHERE
              p_partkey = l_partkey
              AND s_suppkey = l_suppkey
              AND l_orderkey = o_orderkey
              AND o_custkey = c_custkey
              AND c_nationkey = n1.n_nationkey
              AND n1.n_regionkey = r_regionkey
              AND r_name = 'AMERICA'
              AND s_nationkey = n2.n_nationkey
              AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
              AND p_type = 'ECONOMY ANODIZED STEEL'
      ) AS all_nations
  GROUP BY
      o_year
  ORDER BY
      o_year;
2 values hashing to dbf3e9692c45719c7b16f17cbb102e8a

# Query 09
> SELECT
      nation,
      o_year,
      sum(amount) AS sum_profit
  FROM
      (
          SELECT
              n_name AS nation,
              extract(year FROM o_orderdate) AS o_year,
              l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
          FROM
              part,
              supplier,
              lineitem,
              partsupp,
              orders,
              nation
          WHERE
              s_suppkey = l_suppkey
              AND ps_suppkey = l_suppkey
              AND ps_partkey = l_partkey
              AND p_partkey = l_partkey
              AND o_orderkey = l_orderkey
              AND s_nationkey = n_nationkey
              AND p_name like '%green%'
      ) AS profit
  GROUP BY
      nation,
      o_year
  ORDER BY
      nation,
      o_year DESC;
173 values hashing to 1c75ecd76f3215730caea3bebc3cd475

# Query 10
> SELECT
      c_custkey,
      c_name,
      sum(l_extendedprice * (1 - l_discount)) AS revenue,
      c_acctbal,
      n_name,
      c_address,
      c_phone,
      c_comment
  FROM
      customer,
      orders,
      lineitem,
      nation
  WHERE
      c_custkey = o_custkey
      AND l_orderkey = o_orderkey
      AND o_orderdate >= DATE '1993-10-01'
      AND o_orderdate < DATE '1994-01-01'
      AND o_orderdate < DATE '1993-10-01' + INTERVAL '3' month
      AND l_returnflag = 'R'
      AND c_nationkey = n_nationkey
  GROUP BY
      c_custkey,
      c_name,
      c_acctbal,
      c_phone,
      n_name,
      c_address,
      c_comment
  ORDER BY
      revenue DESC;
366 values hashing to 23dd20e994576aec9e5898b128a6b5a5

# Query 11
> SELECT
      ps_partkey,
      sum(ps_supplycost * ps_availqty) AS value
  FROM
      partsupp,
      supplier,
      nation
  WHERE
      ps_suppkey = s_suppkey
      AND s_nationkey = n_nationkey
      AND n_name = 'GERMANY'
  GROUP BY
      ps_partkey having
          sum(ps_supplycost * ps_availqty) > (
              SELECT
                  sum(ps_supplycost * ps_availqty) * 0.0001
              FROM
                  partsupp,
                  supplier,
                  nation
              WHERE
                  ps_suppkey = s_suppkey
                  AND s_nationkey = n_nationkey
                  AND n_name = 'GERMANY'
          )
  ORDER BY
      value DESC;
154 values hashing to 24bfe9cb93f06a41c7b23e560cb06ba2

# Query 12
> SELECT
      l_shipmode,
      sum(case
          when o_orderpriority = '1-URGENT'
              or o_orderpriority = '2-HIGH'
              then 1
          else 0
      end) AS high_line_count,
      sum(case
          when o_orderpriority <> '1-URGENT'
              AND o_orderpriority <> '2-HIGH'
              then 1
          else 0
      end) AS low_line_count
  FROM
      orders,
      lineitem
  WHERE
      o_orderkey = l_orderkey
      AND l_shipmode IN ('MAIL', 'SHIP')
      AND l_commitdate < l_receiptdate
      AND l_shipdate < l_commitdate
      AND l_receiptdate >= DATE '1994-01-01'
      AND l_receiptdate < DATE '1994-01-01' + INTERVAL '1' year
  GROUP BY
      l_shipmode
  ORDER BY
      l_shipmode;
2 values hashing to 3c31b94c99bd77e96003c2059416ed7a

# Query 13
> SELECT
      c_count,
      count(*) AS custdist
  FROM
      (
          SELECT
              c_custkey,
              count(o_orderkey) c_count
          FROM
              customer LEFT OUTER JOIN orders ON
                  c_custkey = o_custkey
                  AND o_comment NOT LIKE '%special%requests%'
          GROUP BY
              c_custkey
      ) AS c_orders
  GROUP BY
      c_count
  ORDER BY
      custdist DESC,
      c_count DESC;
24 values hashing to 0425a49d65f09ba044a8ae4e34fe2fef

# Query 14
> SELECT
      100.00 * sum(case
          when p_type like 'PROMO%'
              then l_extendedprice * (1 - l_discount)
          else 0
      end) / sum(l_extendedprice * (1 - l_discount)) AS promo_revenue
  FROM
      lineitem,
      part
  WHERE
      l_partkey = p_partkey
      AND l_shipdate >= DATE '1995-09-01'
      AND l_shipdate < DATE '1995-09-01' + INTERVAL '1' month;
1 values hashing to 52009b01ec2cea22a360dbb1de1e5acf

# Query 15
> SELECT
      s_suppkey,
      s_name,
      s_address,
      s_phone,
      total_revenue
  FROM
      supplier,
      revenue
  WHERE
      s_suppkey = supplier_no
      AND total_revenue = (
          SELECT
              max(total_revenue)
          FROM
              revenue
      )
  ORDER BY
      s_suppkey;
1 values hashing to 9e8303c8b3865868589f81a278b839c1

# Query 16
> SELECT
      p_brand,
      p_type,
      p_size,
      count(DISTINCT ps_suppkey) AS supplier_cnt
  FROM
      partsupp,
      part
  WHERE
      p_partkey = ps_partkey
      AND p_brand <> 'Brand#45'
      AND p_type NOT LIKE 'MEDIUM POLISHED%'
      AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
      AND ps_suppkey NOT IN (
          SELECT
              s_suppkey
          FROM
              supplier
          WHERE
              s_comment like '%Customer%Complaints%'
      )
  GROUP BY
      p_brand,
      p_type,
      p_size
  ORDER BY
      supplier_cnt DESC,
      p_brand,
      p_type,
      p_size;
309 values hashing to 56052ce25cb3626bb434bf1b77d699b9

# Query 17
> SELECT
    sum(l_extendedprice) / 7.0 AS avg_yearly
  FROM
    lineitem,
    part
  WHERE
    p_partkey = l_partkey
    AND p_brand = 'Brand#23'
    AND p_container = 'MED BOX'
    AND l_quantity < (
      SELECT
        0.2 * avg(l_quantity)
      FROM
        lineitem
      WHERE
        l_partkey = p_partkey
    );
1 values hashing to 6ea48615d6dd1ff31045cd67a15ef60a

# Query 18
> SELECT
      c_name,
      c_custkey,
      o_orderkey,
      o_orderdate,
      o_totalprice,
      sum(l_quantity)
  FROM
      customer,
      orders,
      lineitem
  WHERE
      o_orderkey IN (
          SELECT
              l_orderkey
          FROM
              lineitem
          GROUP BY
              l_orderkey having
                  sum(l_quantity) > 300
      )
      AND c_custkey = o_custkey
      AND o_orderkey = l_orderkey
  GROUP BY
      c_name,
      c_custkey,
      o_orderkey,
      o_orderdate,
      o_totalprice
  ORDER BY
      o_totalprice DESC,
      o_orderdate;
3 values hashing to 870490f2a7ea6ec18625e8f96cc91815

# Query 19
> SELECT
      sum(l_extendedprice* (1 - l_discount)) AS revenue
  FROM
      lineitem,
      part
  WHERE
      (
          p_partkey = l_partkey
          AND p_brand = 'Brand#12'
          AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
          AND l_quantity >= CAST (1 AS smallint) AND l_quantity <= CAST (1 + 10 AS smallint)
          AND p_size BETWEEN CAST (1 AS smallint) AND CAST (5 AS smallint)
          AND l_shipmode IN ('AIR', 'AIR REG')
          AND l_shipinstruct = 'DELIVER IN PERSON'
      )
      or
      (
          p_partkey = l_partkey
          AND p_brand = 'Brand#23'
          AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
          AND l_quantity >= CAST (10 AS smallint) AND l_quantity <= CAST (10 + 10 AS smallint)
          AND p_size BETWEEN CAST (1 AS smallint) AND CAST (10 AS smallint)
          AND l_shipmode IN ('AIR', 'AIR REG')
          AND l_shipinstruct = 'DELIVER IN PERSON'
      )
      or
      (
          p_partkey = l_partkey
          AND p_brand = 'Brand#34'
          AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
          AND l_quantity >= CAST (20 AS smallint) AND l_quantity <= CAST (20 + 10 AS smallint)
          AND p_size BETWEEN CAST (1 AS smallint) AND CAST (15 AS smallint)
          AND l_shipmode IN ('AIR', 'AIR REG')
          AND l_shipinstruct = 'DELIVER IN PERSON'
      );
1 values hashing to 7df1074bd6f415369eb335bff3ad1781

# Query 20
> SELECT
      s_name,
      s_address
  FROM
      supplier,
      nation
  WHERE
      s_suppkey IN (
          SELECT
              ps_suppkey
          FROM
              partsupp
          WHERE
              ps_partkey IN (
                  SELECT
                      p_partkey
                  FROM
                      part
                  WHERE
                      p_name like 'forest%'
              )
              AND ps_availqty > (
                  SELECT
                      0.5 * sum(l_quantity)
                  FROM
                      lineitem
                  WHERE
                      l_partkey = ps_partkey
                      AND l_suppkey = ps_suppkey
                      AND l_shipdate >= DATE '1995-01-01'
                      AND l_shipdate < DATE '1995-01-01' + INTERVAL '1' year
              )
      )
      AND s_nationkey = n_nationkey
      AND n_name = 'CANADA'
  ORDER BY
      s_name;
0 values hashing to d41d8cd98f00b204e9800998ecf8427e

# Query 21
> SELECT
      s_name,
      count(*) AS numwait
  FROM
      supplier,
      lineitem l1,
      orders,
      nation
  WHERE
      s_suppkey = l1.l_suppkey
      AND o_orderkey = l1.l_orderkey
      AND o_orderstatus = 'F'
      AND l1.l_receiptdate > l1.l_commitdate
      AND EXISTS (
          SELECT
              *
          FROM
              lineitem l2
          WHERE
              l2.l_orderkey = l1.l_orderkey
              AND l2.l_suppkey <> l1.l_suppkey
      )
      AND not EXISTS (
          SELECT
              *
          FROM
              lineitem l3
          WHERE
              l3.l_orderkey = l1.l_orderkey
              AND l3.l_suppkey <> l1.l_suppkey
              AND l3.l_receiptdate > l3.l_commitdate
      )
      AND s_nationkey = n_nationkey
      AND n_name = 'SAUDI ARABIA'
  GROUP BY
      s_name
  ORDER BY
      numwait DESC,
      s_name;
2 values hashing to db1192d6dd3917adecee80378a1e60b2

# Query 22
> SELECT
      cntrycode,
      count(*) AS numcust,
      sum(c_acctbal) AS totacctbal
  FROM
      (
          SELECT
              substring(c_phone, 1, 2) AS cntrycode, c_acctbal
          FROM
              customer
          WHERE
              substring(c_phone, 1, 2)
              IN ('13', '31', '23', '29', '30', '18', '17')
              AND c_acctbal
                  > (
                          SELECT
                              avg(c_acctbal)
                          FROM
                              customer
                          WHERE
                              c_acctbal > 0.00
                              AND substring(c_phone, 1, 2)
                                  IN (
                                          '13',
                                          '31',
                                          '23',
                                          '29',
                                          '30',
                                          '18',
                                          '17'
                                      )
                      )
              AND NOT
                      EXISTS(
                          SELECT
                              *
                          FROM
                              orders
                          WHERE
                              o_custkey = c_custkey
                      )
      )
          AS custsale
  GROUP BY
      cntrycode
  ORDER BY
      cntrycode;
7 values hashing to 3782c67124c71b5bcb3460934dec46de

################################################
# With indexes
################################################

> CREATE INDEX pk_nation_nationkey ON nation (n_nationkey ASC)

> CREATE INDEX fk_nation_regionkey ON nation (n_regionkey ASC)

> CREATE INDEX pk_region_regionkey ON region (r_regionkey ASC)

> CREATE INDEX pk_part_partkey ON part (p_partkey ASC)

> CREATE INDEX pk_supplier_suppkey ON supplier (s_suppkey ASC)

> CREATE INDEX fk_supplier_nationkey ON supplier (s_nationkey ASC)

> CREATE INDEX pk_partsupp_partkey_suppkey ON partsupp (ps_partkey ASC, ps_suppkey ASC)

> CREATE INDEX fk_partsupp_partkey ON partsupp (ps_partkey ASC)

> CREATE INDEX fk_partsupp_suppkey ON partsupp (ps_suppkey ASC)

> CREATE INDEX pk_customer_custkey ON customer (c_custkey ASC)

> CREATE INDEX fk_customer_nationkey ON customer (c_nationkey ASC)

> CREATE INDEX pk_orders_orderkey ON orders (o_orderkey ASC)

> CREATE INDEX fk_orders_custkey ON orders (o_custkey ASC)

> CREATE INDEX pk_lineitem_orderkey_linenumber ON lineitem (l_orderkey ASC, l_linenumber ASC)

> CREATE INDEX fk_lineitem_orderkey ON lineitem (l_orderkey ASC)

> CREATE INDEX fk_lineitem_partkey ON lineitem (l_partkey ASC)

> CREATE INDEX fk_lineitem_suppkey ON lineitem (l_suppkey ASC)

> CREATE INDEX fk_lineitem_partsuppkey ON lineitem (l_partkey ASC, l_suppkey ASC)

# Query 01
> SELECT
    l_returnflag,
    l_linestatus,
    sum(l_quantity) AS sum_qty,
    sum(l_extendedprice) AS sum_base_price,
    sum(l_extendedprice * (1 - l_discount)) AS sum_disc_price,
    sum(l_extendedprice * (1 - l_discount) * (1 + l_tax)) AS sum_charge,
    avg(l_quantity) AS avg_qty,
    avg(l_extendedprice) AS avg_price,
    avg(l_discount) AS avg_disc,
    count(*) AS count_order
  FROM
    lineitem
  WHERE
    l_shipdate <= DATE '1998-12-01' - INTERVAL '60' day
  GROUP BY
    l_returnflag,
    l_linestatus
  ORDER BY
    l_returnflag,
    l_linestatus;
4 values hashing to 87d2cbecfc8cdcd9c9614dfb7e6d236f

# Query 02
> SELECT
    s_acctbal,
    s_name,
    n_name,
    p_partkey,
    p_mfgr,
    s_address,
    s_phone,
    s_comment
  FROM
    part, supplier, partsupp, nation, region
  WHERE
    p_partkey = ps_partkey
    AND s_suppkey = ps_suppkey
    AND p_size = CAST (15 AS smallint)
    AND p_type LIKE '%BRASS'
    AND s_nationkey = n_nationkey
    AND n_regionkey = r_regionkey
    AND r_name = 'EUROPE'
    AND ps_supplycost
        = (
                SELECT
                    min(ps_supplycost)
                FROM
                    partsupp, supplier, nation, region
                WHERE
                    p_partkey = ps_partkey
                    AND s_suppkey = ps_suppkey
                    AND s_nationkey = n_nationkey
                    AND n_regionkey = r_regionkey
                    AND r_name = 'EUROPE'
            )
  ORDER BY
    s_acctbal DESC, n_name, s_name, p_partkey;
5 values hashing to b3bd5f8adc1fa57a7453200db018440e

# Query 03
> SELECT
      l_orderkey,
      sum(l_extendedprice * (1 - l_discount)) AS revenue,
      o_orderdate,
      o_shippriority
  FROM
      customer,
      orders,
      lineitem
  WHERE
      c_mktsegment = 'BUILDING'
      AND c_custkey = o_custkey
      AND l_orderkey = o_orderkey
      AND o_orderdate < DATE '1995-03-15'
      AND l_shipdate > DATE '1995-03-15'
  GROUP BY
      l_orderkey,
      o_orderdate,
      o_shippriority
  ORDER BY
      revenue DESC,
      o_orderdate;
127 values hashing to 637be0ff3f50cd612b004a69958bfccb

# Query 04
> SELECT
      o_orderpriority,
      count(*) AS order_count
  FROM
      orders
  WHERE
      o_orderdate >= DATE '1993-07-01'
      AND o_orderdate < DATE '1993-07-01' + INTERVAL '3' month
      AND EXISTS (
          SELECT
              *
          FROM
              lineitem
          WHERE
              l_orderkey = o_orderkey
              AND l_commitdate < l_receiptdate
      )
  GROUP BY
      o_orderpriority
  ORDER BY
      o_orderpriority;
4 values hashing to 320decef503bc240bc73101fc659a1db

# Query 05
> SELECT
      n_name,
      sum(l_extendedprice * (1 - l_discount)) AS revenue
  FROM
      customer,
      orders,
      lineitem,
      supplier,
      nation,
      region
  WHERE
      c_custkey = o_custkey
      AND l_orderkey = o_orderkey
      AND l_suppkey = s_suppkey
      AND c_nationkey = s_nationkey
      AND s_nationkey = n_nationkey
      AND n_regionkey = r_regionkey
      AND r_name = 'ASIA'
      AND o_orderdate >= DATE '1994-01-01'
      AND o_orderdate < DATE '1995-01-01'
  GROUP BY
      n_name
  ORDER BY
      revenue DESC;
5 values hashing to dca91bd79c6ed3add8824f2b5a8d03f7

# Query 06
> SELECT
      sum(l_extendedprice * l_discount) AS revenue
  FROM
      lineitem
  WHERE
      l_quantity < 24
      AND l_shipdate >= DATE '1994-01-01'
      AND l_shipdate < DATE '1994-01-01' + INTERVAL '1' year
      AND l_discount BETWEEN 0.06 - 0.01 AND 0.07;
1 values hashing to d9c979f1eed5940788ff3653321acac4

# Query 07
> SELECT
      supp_nation,
      cust_nation,
      l_year,
      sum(volume) AS revenue
  FROM
      (
          SELECT
              n1.n_name AS supp_nation,
              n2.n_name AS cust_nation,
              extract(year FROM l_shipdate) AS l_year,
              l_extendedprice * (1 - l_discount) AS volume
          FROM
              supplier,
              lineitem,
              orders,
              customer,
              nation n1,
              nation n2
          WHERE
              s_suppkey = l_suppkey
              AND o_orderkey = l_orderkey
              AND c_custkey = o_custkey
              AND s_nationkey = n1.n_nationkey
              AND c_nationkey = n2.n_nationkey
              AND (
                  (n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY')
                  or (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE')
              )
              AND l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
      ) AS shipping
  GROUP BY
      supp_nation,
      cust_nation,
      l_year
  ORDER BY
      supp_nation,
      cust_nation,
      l_year;
4 values hashing to dbb58f987a054228f1586249b2721a0a

# Query 08
> SELECT
      o_year,
      sum(case
          when nation = 'BRAZIL' then volume
          else 0
      end) / sum(volume) AS mkt_share
  FROM
      (
          SELECT
              extract(year FROM o_orderdate) AS o_year,
              l_extendedprice * (1 - l_discount) AS volume,
              n2.n_name AS nation
          FROM
              part,
              supplier,
              lineitem,
              orders,
              customer,
              nation n1,
              nation n2,
              region
          WHERE
              p_partkey = l_partkey
              AND s_suppkey = l_suppkey
              AND l_orderkey = o_orderkey
              AND o_custkey = c_custkey
              AND c_nationkey = n1.n_nationkey
              AND n1.n_regionkey = r_regionkey
              AND r_name = 'AMERICA'
              AND s_nationkey = n2.n_nationkey
              AND o_orderdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
              AND p_type = 'ECONOMY ANODIZED STEEL'
      ) AS all_nations
  GROUP BY
      o_year
  ORDER BY
      o_year;
2 values hashing to dbf3e9692c45719c7b16f17cbb102e8a

# Query 09
> SELECT
      nation,
      o_year,
      sum(amount) AS sum_profit
  FROM
      (
          SELECT
              n_name AS nation,
              extract(year FROM o_orderdate) AS o_year,
              l_extendedprice * (1 - l_discount) - ps_supplycost * l_quantity AS amount
          FROM
              part,
              supplier,
              lineitem,
              partsupp,
              orders,
              nation
          WHERE
              s_suppkey = l_suppkey
              AND ps_suppkey = l_suppkey
              AND ps_partkey = l_partkey
              AND p_partkey = l_partkey
              AND o_orderkey = l_orderkey
              AND s_nationkey = n_nationkey
              AND p_name like '%green%'
      ) AS profit
  GROUP BY
      nation,
      o_year
  ORDER BY
      nation,
      o_year DESC;
173 values hashing to 1c75ecd76f3215730caea3bebc3cd475

# Query 10
> SELECT
      c_custkey,
      c_name,
      sum(l_extendedprice * (1 - l_discount)) AS revenue,
      c_acctbal,
      n_name,
      c_address,
      c_phone,
      c_comment
  FROM
      customer,
      orders,
      lineitem,
      nation
  WHERE
      c_custkey = o_custkey
      AND l_orderkey = o_orderkey
      AND o_orderdate >= DATE '1993-10-01'
      AND o_orderdate < DATE '1994-01-01'
      AND o_orderdate < DATE '1993-10-01' + INTERVAL '3' month
      AND l_returnflag = 'R'
      AND c_nationkey = n_nationkey
  GROUP BY
      c_custkey,
      c_name,
      c_acctbal,
      c_phone,
      n_name,
      c_address,
      c_comment
  ORDER BY
      revenue DESC;
366 values hashing to 23dd20e994576aec9e5898b128a6b5a5

# Query 11
> SELECT
      ps_partkey,
      sum(ps_supplycost * ps_availqty) AS value
  FROM
      partsupp,
      supplier,
      nation
  WHERE
      ps_suppkey = s_suppkey
      AND s_nationkey = n_nationkey
      AND n_name = 'GERMANY'
  GROUP BY
      ps_partkey having
          sum(ps_supplycost * ps_availqty) > (
              SELECT
                  sum(ps_supplycost * ps_availqty) * 0.0001
              FROM
                  partsupp,
                  supplier,
                  nation
              WHERE
                  ps_suppkey = s_suppkey
                  AND s_nationkey = n_nationkey
                  AND n_name = 'GERMANY'
          )
  ORDER BY
      value DESC;
154 values hashing to 24bfe9cb93f06a41c7b23e560cb06ba2

# Query 12
> SELECT
      l_shipmode,
      sum(case
          when o_orderpriority = '1-URGENT'
              or o_orderpriority = '2-HIGH'
              then 1
          else 0
      end) AS high_line_count,
      sum(case
          when o_orderpriority <> '1-URGENT'
              AND o_orderpriority <> '2-HIGH'
              then 1
          else 0
      end) AS low_line_count
  FROM
      orders,
      lineitem
  WHERE
      o_orderkey = l_orderkey
      AND l_shipmode IN ('MAIL', 'SHIP')
      AND l_commitdate < l_receiptdate
      AND l_shipdate < l_commitdate
      AND l_receiptdate >= DATE '1994-01-01'
      AND l_receiptdate < DATE '1994-01-01' + INTERVAL '1' year
  GROUP BY
      l_shipmode
  ORDER BY
      l_shipmode;
2 values hashing to 3c31b94c99bd77e96003c2059416ed7a

# Query 13
> SELECT
      c_count,
      count(*) AS custdist
  FROM
      (
          SELECT
              c_custkey,
              count(o_orderkey) c_count
          FROM
              customer LEFT OUTER JOIN orders ON
                  c_custkey = o_custkey
                  AND o_comment NOT LIKE '%special%requests%'
          GROUP BY
              c_custkey
      ) AS c_orders
  GROUP BY
      c_count
  ORDER BY
      custdist DESC,
      c_count DESC;
24 values hashing to 0425a49d65f09ba044a8ae4e34fe2fef

# Query 14
> SELECT
      100.00 * sum(case
          when p_type like 'PROMO%'
              then l_extendedprice * (1 - l_discount)
          else 0
      end) / sum(l_extendedprice * (1 - l_discount)) AS promo_revenue
  FROM
      lineitem,
      part
  WHERE
      l_partkey = p_partkey
      AND l_shipdate >= DATE '1995-09-01'
      AND l_shipdate < DATE '1995-09-01' + INTERVAL '1' month;
1 values hashing to 52009b01ec2cea22a360dbb1de1e5acf

# Query 15
> SELECT
      s_suppkey,
      s_name,
      s_address,
      s_phone,
      total_revenue
  FROM
      supplier,
      revenue
  WHERE
      s_suppkey = supplier_no
      AND total_revenue = (
          SELECT
              max(total_revenue)
          FROM
              revenue
      )
  ORDER BY
      s_suppkey;
1 values hashing to 9e8303c8b3865868589f81a278b839c1

# Query 16
> SELECT
      p_brand,
      p_type,
      p_size,
      count(DISTINCT ps_suppkey) AS supplier_cnt
  FROM
      partsupp,
      part
  WHERE
      p_partkey = ps_partkey
      AND p_brand <> 'Brand#45'
      AND p_type NOT LIKE 'MEDIUM POLISHED%'
      AND p_size IN (49, 14, 23, 45, 19, 3, 36, 9)
      AND ps_suppkey NOT IN (
          SELECT
              s_suppkey
          FROM
              supplier
          WHERE
              s_comment like '%Customer%Complaints%'
      )
  GROUP BY
      p_brand,
      p_type,
      p_size
  ORDER BY
      supplier_cnt DESC,
      p_brand,
      p_type,
      p_size;
309 values hashing to 56052ce25cb3626bb434bf1b77d699b9

# Query 17
> SELECT
    sum(l_extendedprice) / 7.0 AS avg_yearly
  FROM
    lineitem,
    part
  WHERE
    p_partkey = l_partkey
    AND p_brand = 'Brand#23'
    AND p_container = 'MED BOX'
    AND l_quantity < (
      SELECT
        0.2 * avg(l_quantity)
      FROM
        lineitem
      WHERE
        l_partkey = p_partkey
    );
1 values hashing to 6ea48615d6dd1ff31045cd67a15ef60a

# Query 18
> SELECT
      c_name,
      c_custkey,
      o_orderkey,
      o_orderdate,
      o_totalprice,
      sum(l_quantity)
  FROM
      customer,
      orders,
      lineitem
  WHERE
      o_orderkey IN (
          SELECT
              l_orderkey
          FROM
              lineitem
          GROUP BY
              l_orderkey having
                  sum(l_quantity) > 300
      )
      AND c_custkey = o_custkey
      AND o_orderkey = l_orderkey
  GROUP BY
      c_name,
      c_custkey,
      o_orderkey,
      o_orderdate,
      o_totalprice
  ORDER BY
      o_totalprice DESC,
      o_orderdate;
3 values hashing to 870490f2a7ea6ec18625e8f96cc91815

# Query 19
> SELECT
      sum(l_extendedprice* (1 - l_discount)) AS revenue
  FROM
      lineitem,
      part
  WHERE
      (
          p_partkey = l_partkey
          AND p_brand = 'Brand#12'
          AND p_container IN ('SM CASE', 'SM BOX', 'SM PACK', 'SM PKG')
          AND l_quantity >= CAST (1 AS smallint) AND l_quantity <= CAST (1 + 10 AS smallint)
          AND p_size BETWEEN CAST (1 AS smallint) AND CAST (5 AS smallint)
          AND l_shipmode IN ('AIR', 'AIR REG')
          AND l_shipinstruct = 'DELIVER IN PERSON'
      )
      or
      (
          p_partkey = l_partkey
          AND p_brand = 'Brand#23'
          AND p_container IN ('MED BAG', 'MED BOX', 'MED PKG', 'MED PACK')
          AND l_quantity >= CAST (10 AS smallint) AND l_quantity <= CAST (10 + 10 AS smallint)
          AND p_size BETWEEN CAST (1 AS smallint) AND CAST (10 AS smallint)
          AND l_shipmode IN ('AIR', 'AIR REG')
          AND l_shipinstruct = 'DELIVER IN PERSON'
      )
      or
      (
          p_partkey = l_partkey
          AND p_brand = 'Brand#34'
          AND p_container IN ('LG CASE', 'LG BOX', 'LG PACK', 'LG PKG')
          AND l_quantity >= CAST (20 AS smallint) AND l_quantity <= CAST (20 + 10 AS smallint)
          AND p_size BETWEEN CAST (1 AS smallint) AND CAST (15 AS smallint)
          AND l_shipmode IN ('AIR', 'AIR REG')
          AND l_shipinstruct = 'DELIVER IN PERSON'
      );
1 values hashing to 7df1074bd6f415369eb335bff3ad1781

# Query 20
> SELECT
      s_name,
      s_address
  FROM
      supplier,
      nation
  WHERE
      s_suppkey IN (
          SELECT
              ps_suppkey
          FROM
              partsupp
          WHERE
              ps_partkey IN (
                  SELECT
                      p_partkey
                  FROM
                      part
                  WHERE
                      p_name like 'forest%'
              )
              AND ps_availqty > (
                  SELECT
                      0.5 * sum(l_quantity)
                  FROM
                      lineitem
                  WHERE
                      l_partkey = ps_partkey
                      AND l_suppkey = ps_suppkey
                      AND l_shipdate >= DATE '1995-01-01'
                      AND l_shipdate < DATE '1995-01-01' + INTERVAL '1' year
              )
      )
      AND s_nationkey = n_nationkey
      AND n_name = 'CANADA'
  ORDER BY
      s_name;
0 values hashing to d41d8cd98f00b204e9800998ecf8427e

# Query 21
> SELECT
      s_name,
      count(*) AS numwait
  FROM
      supplier,
      lineitem l1,
      orders,
      nation
  WHERE
      s_suppkey = l1.l_suppkey
      AND o_orderkey = l1.l_orderkey
      AND o_orderstatus = 'F'
      AND l1.l_receiptdate > l1.l_commitdate
      AND EXISTS (
          SELECT
              *
          FROM
              lineitem l2
          WHERE
              l2.l_orderkey = l1.l_orderkey
              AND l2.l_suppkey <> l1.l_suppkey
      )
      AND not EXISTS (
          SELECT
              *
          FROM
              lineitem l3
          WHERE
              l3.l_orderkey = l1.l_orderkey
              AND l3.l_suppkey <> l1.l_suppkey
              AND l3.l_receiptdate > l3.l_commitdate
      )
      AND s_nationkey = n_nationkey
      AND n_name = 'SAUDI ARABIA'
  GROUP BY
      s_name
  ORDER BY
      numwait DESC,
      s_name;
2 values hashing to db1192d6dd3917adecee80378a1e60b2

# Query 22
> SELECT
      cntrycode,
      count(*) AS numcust,
      sum(c_acctbal) AS totacctbal
  FROM
      (
          SELECT
              substring(c_phone, 1, 2) AS cntrycode, c_acctbal
          FROM
              customer
          WHERE
              substring(c_phone, 1, 2)
              IN ('13', '31', '23', '29', '30', '18', '17')
              AND c_acctbal
                  > (
                          SELECT
                              avg(c_acctbal)
                          FROM
                              customer
                          WHERE
                              c_acctbal > 0.00
                              AND substring(c_phone, 1, 2)
                                  IN (
                                          '13',
                                          '31',
                                          '23',
                                          '29',
                                          '30',
                                          '18',
                                          '17'
                                      )
                      )
              AND NOT
                      EXISTS(
                          SELECT
                              *
                          FROM
                              orders
                          WHERE
                              o_custkey = c_custkey
                      )
      )
          AS custsale
  GROUP BY
      cntrycode
  ORDER BY
      cntrycode;
7 values hashing to 3782c67124c71b5bcb3460934dec46de

# A cluster with several workers splits the snapshot across them, and must
# produce exactly the data of the single worker above.
> CREATE CLUSTER tpch_multi SIZE '${arg.multi-worker-replica-size}'

> BEGIN
> CREATE SOURCE gen_multi
  IN CLUSTER tpch_multi
  FROM LOAD GENERATOR TPCH (SCALE FACTOR .01, UP TO 100)

> CREATE TABLE customer_multi FROM SOURCE gen_multi (REFERENCE customer);
> CREATE TABLE lineitem_multi FROM SOURCE gen_multi (REFERENCE lineitem);
> CREATE TABLE nation_multi FROM SOURCE gen_multi (REFERENCE nation);
> CREATE TABLE orders_multi FROM SOURCE gen_multi (REFERENCE orders);
> CREATE TABLE part_multi FROM SOURCE gen_multi (REFERENCE part);
> CREATE TABLE partsupp_multi FROM SOURCE gen_multi (REFERENCE partsupp);
> CREATE TABLE region_multi FROM SOURCE gen_multi (REFERENCE region);
> CREATE TABLE supplier_multi FROM SOURCE gen_multi (REFERENCE supplier);
> COMMIT

> SELECT
    (SELECT count(*) FROM (SELECT * FROM customer EXCEPT ALL SELECT * FROM customer_multi)),
    (SELECT count(*) FROM (SELECT * FROM customer_multi EXCEPT ALL SELECT * FROM customer)),
    (SELECT count(*) FROM (SELECT * FROM lineitem EXCEPT ALL SELECT * FROM lineitem_multi)),
    (SELECT count(*) FROM (SELECT * FROM lineitem_multi EXCEPT ALL SELECT * FROM lineitem)),
    (SELECT count(*) FROM (SELECT * FROM nation EXCEPT ALL SELECT * FROM nation_multi)),
    (SELECT count(*) FROM (SELECT * FROM nation_multi EXCEPT ALL SELECT * FROM nation)),
    (SELECT count(*) FROM (SELECT * FROM orders EXCEPT ALL SELECT * FROM orders_multi)),
    (SELECT count(*) FROM (SELECT * FROM orders_multi EXCEPT ALL SELECT * FROM orders)),
    (SELECT count(*) FROM (SELECT * FROM part EXCEPT ALL SELECT * FROM part_multi)),
    (SELECT count(*) FROM (SELECT * FROM part_multi EXCEPT ALL SELECT * FROM part)),
    (SELECT count(*) FROM (SELECT * FROM partsupp EXCEPT ALL SELECT * FROM partsupp_multi)),
    (SELECT count(*) FROM (SELECT * FROM partsupp_multi EXCEPT ALL SELECT * FROM partsupp)),
    (SELECT count(*) FROM (SELECT * FROM region EXCEPT ALL SELECT * FROM region_multi)),
    (SELECT count(*) FROM (SELECT * FROM region_multi EXCEPT ALL SELECT * FROM region)),
    (SELECT count(*) FROM (SELECT * FROM supplier EXCEPT ALL SELECT * FROM supplier_multi)),
    (SELECT count(*) FROM (SELECT * FROM supplier_multi EXCEPT ALL SELECT * FROM supplier))
0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0

> DROP SOURCE gen_multi CASCADE

> DROP SOURCE gen CASCADE

# Ticking sources on several workers report running again after their replica
# restarts past the snapshot. Only one worker ticks and only one reports
# health, so use several sources to cover the case where they differ.
> CREATE SOURCE tick1 IN CLUSTER tpch_multi FROM LOAD GENERATOR TPCH (SCALE FACTOR .001, TICK INTERVAL '0.05s')
> CREATE TABLE tick1_orders FROM SOURCE tick1 (REFERENCE orders);
> CREATE SOURCE tick2 IN CLUSTER tpch_multi FROM LOAD GENERATOR TPCH (SCALE FACTOR .001, TICK INTERVAL '0.05s')
> CREATE TABLE tick2_orders FROM SOURCE tick2 (REFERENCE orders);
> CREATE SOURCE tick3 IN CLUSTER tpch_multi FROM LOAD GENERATOR TPCH (SCALE FACTOR .001, TICK INTERVAL '0.05s')
> CREATE TABLE tick3_orders FROM SOURCE tick3 (REFERENCE orders);
> CREATE SOURCE tick4 IN CLUSTER tpch_multi FROM LOAD GENERATOR TPCH (SCALE FACTOR .001, TICK INTERVAL '0.05s')
> CREATE TABLE tick4_orders FROM SOURCE tick4 (REFERENCE orders);
> CREATE SOURCE tick5 IN CLUSTER tpch_multi FROM LOAD GENERATOR TPCH (SCALE FACTOR .001, TICK INTERVAL '0.05s')
> CREATE TABLE tick5_orders FROM SOURCE tick5 (REFERENCE orders);
> CREATE SOURCE tick6 IN CLUSTER tpch_multi FROM LOAD GENERATOR TPCH (SCALE FACTOR .001, TICK INTERVAL '0.05s')
> CREATE TABLE tick6_orders FROM SOURCE tick6 (REFERENCE orders);

> SELECT count(*) FROM mz_internal.mz_source_statuses WHERE name LIKE 'tick_' AND status = 'running'
6

# Restarting at offset 1 would replay only the snapshot.
> SELECT min("offset") > 10 FROM (
    SELECT "offset" FROM tick1 UNION ALL SELECT "offset" FROM tick2 UNION ALL
    SELECT "offset" FROM tick3 UNION ALL SELECT "offset" FROM tick4 UNION ALL
    SELECT "offset" FROM tick5 UNION ALL SELECT "offset" FROM tick6)
true

> ALTER CLUSTER tpch_multi SET (REPLICATION FACTOR 0)

> SELECT count(*) FROM mz_internal.mz_source_statuses WHERE name LIKE 'tick_' AND status = 'paused'
6

> ALTER CLUSTER tpch_multi SET (REPLICATION FACTOR 1)

> SELECT count(*) FROM mz_internal.mz_source_statuses WHERE name LIKE 'tick_' AND status = 'running'
6

> SELECT count(*) FROM tick1_orders
1500

> DROP CLUSTER tpch_multi CASCADE
