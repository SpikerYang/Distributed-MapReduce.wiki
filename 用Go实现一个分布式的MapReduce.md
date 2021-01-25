# 一、简介
本项目基于MIT 6.824 lab1 实现了一个简易的分布式MapReduce

# 二、MapReduce
MapReduce是Google提出的一种适用于大规模数据的分布式计算框架。\
Paper link： https://research.google/pubs/pub62/ 

# 三、lab1的要求
Master可以实现任务分发 \
Worker需要实现通过rpc从Master获取任务，执行任务，再反馈任务结果给Master \
\
Parallelism: Worker需要支持并行， 即一个Master向多个Worker分配任务，多个worker并行执行任务 \
Fault Tolerance: Worker fail 或者Worker执行任务超时都认为任务失败，Master需要重新为这个任务分配Worker，执行任务失败的Worker不应该产生不完整的输出文件

# 四、设计思路
## 1. 一些约定
M: Map任务的数量， 暂定为输入文件的数量（即一个输入文件对应一个Map任务）\
R: Reduce任务的数量， 即最终输出文件的数量\
Intermediate File: Map任务产生的中间文件， 共有 M * R 个，命名为“mr-X-Y”，X为Map任务id， Y为Reduce任务id\
输出文件: Reduce任务产生的输出文件，命名为“mr-out-Y”，Y为Reduce任务id\
GetTaskTimeOut: Worker获取任务的的间隔\
MaxTaskWaitTime: Master等待Worker执行任务的最长时间（如果在规定时间内没有完成任务即认为worker fail，任务失败）\
\
Phase: 整个MapReduce任务分为四个阶段 \
Init（初始化）\ 
Map \ 
Reduce \ 
Done（完成）\
只有在前一个阶段完成后才能进入后一个阶段，所以Map阶段会出现Worker获取任务需要一直等待的情况(Map任务已经分配完但是还没有全部完成，不能进入Reduce阶段)\
Worker获取任务的等待在Master端实现\
\

