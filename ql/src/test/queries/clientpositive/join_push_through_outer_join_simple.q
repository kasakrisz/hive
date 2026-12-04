-- SORT_QUERY_RESULTS
-- (a LEFT JOIN b) JOIN c, the inner join's condition on a only: greedy join reordering keeps the inner join above
-- the outer join, DP join reordering (DPhyp) moves it below: (a JOIN c) LEFT JOIN b
set hive.optimize.dp.join.threshold=0;

create table pjs_a (k int, c_k int);
create table pjs_b (k int, v int);
create table pjs_c (k int, flag string);

insert into pjs_a values (1, 1), (2, 2), (3, 1), (4, null);
insert into pjs_b values (1, 10), (3, 30);
insert into pjs_c values (1, 'Y'), (2, 'N');

explain cbo
select pjs_a.k, pjs_b.v
from pjs_a left outer join pjs_b on pjs_a.k = pjs_b.k join pjs_c on pjs_a.c_k = pjs_c.k
where pjs_c.flag = 'Y';

set hive.optimize.dp.join.threshold=10;

explain cbo
select pjs_a.k, pjs_b.v
from pjs_a left outer join pjs_b on pjs_a.k = pjs_b.k join pjs_c on pjs_a.c_k = pjs_c.k
where pjs_c.flag = 'Y';

select pjs_a.k, pjs_b.v
from pjs_a left outer join pjs_b on pjs_a.k = pjs_b.k join pjs_c on pjs_a.c_k = pjs_c.k
where pjs_c.flag = 'Y';
