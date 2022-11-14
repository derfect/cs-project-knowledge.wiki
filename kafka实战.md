### 一、kafka基础

**问1：为什么使用kafka，而不是系统间直接发送数据？**

**答1：**1、削峰填谷   2、发送端与消费端解耦的异步式消息传递（也可以同步）

**问2：kafka这个消息引擎系统本质是什么**

答2：本质是消息格式（二进制）+传输协议（点对点+发布订阅）

### 二.kafka术语

**生产者：**向主题发布消息的客户端应用程序称为生产者（Producer），生产者程序向一个或多个主题发送消息，

**消费者：**而订阅这些主题消息的客户端应用程序就被称为消费者（Consumer）。消费者能够同时订阅多个主题的消息。

**broker：**我们把生产者和消费者统称为客户端（Clients）。Kafka的服务器端由被称为Broker的服务进程构成，即一个Kafka集群由多个Broker组成。常见的做法是将不同的Broker进程分散运行在不同的机器上

**分区：**倘若领导者副本积累了太多的数据以至于单台Broker机器都无法容纳了，一个很自然的想法就是，把数据分割成多份保存在不同的Broker上。这种机制就是所谓的分区（Partitioning）。一条消息只能保存到一个分区中。

![image-20211024214352774](/Users/derfect/Library/Application Support/typora-user-images/image-20211024214352774.png)

- **消息位移：**Offset。表示分区中每条消息的位置信息，是一个单调递增且不变的值。
- **副本：**Replica。Kafka中同一条消息能够被拷贝到多个地方以提供数据冗余，这些地方就是所谓的副本。副本还分为领导者副本和追随者副本，各自有不同的角色划分。副本是在分区层级下的，即每个分区可配置多个副本实现高可用。
- **消费者位移：**Consumer Offset。表征消费者消费进度，每个消费者都有自己的消费者位移。
- **消费者组：**Consumer Group。多个消费者实例共同组成一个组来消费一组主题。这组主题中的**每个分区都只会被组内的一个消费者实例消费**，其他消费者实例不能消费它
- **重平衡：**Rebalance。消费者组内某个消费者实例挂掉后，其他消费者实例自动重新分配订阅主题分区的过程。Rebalance是Kafka消费者端实现高可用的重要手段。

**问1：领导者副本和追随者副本有什么区别？**

**答1：**领导者可以进行读写，所有的逻辑都发生在领导者上，追随者只是个备份而已

**问2：为什么有消费者位移，但是没有生产者位移？**

**答2：**因为写入是通过追加写的形式，不需要一个位移作为指示器

**问3：消息写入是追加的形式，那删除呢？**

**答3：**kafka采取消息日志的形式保存数据，消息写满一个日志段，会重启一个新的日志段，定时会扫描可以删除的日志段。

**问4：有什么方式能提高消费并发数？**

**答4：**因为一个分区只能被组内的一个消费者实例（一个消费组多个实例）消费，所以消费的并发数取决于消费者实例和分区数的最小值。

### 三.分区

**问1：分区的主要作用是什么，为什么不使用多个主题代替分区？**

**答1：**主要是高伸缩性（新增机器来提高吞吐量）和负载均衡，也可以利用分区解决消息顺序问题。

### 四.压缩

**问1：kafka什么时候应该开启压缩，什么时候不能？**

**答1：**带宽不够的时候开启压缩，cpu不够的时候不能。

**问2：kafka的压缩、解压过程是什么样的？**

**答2：**生产端压缩、broker端保持、消费端解压

**问3：broker什么时候会进行压缩、解压？**

**答3：**1、生产、消费端压缩算法不同。2、kafka版本不同（V1、V2）消息格式转换。3、broker解压缩消息集合，执行校验

### 五.无消息丢失

**问1：kafka要怎样使用才能保障消息不丢失？**

**答1：**提交保障：1、使用带回调的发送方法  2、设置提高提交重试参数  3、强化已提交的定义配置（写入全部副本后）4、先消费后提交，多线程的时候改自动提交为手动提交  

容灾保障：5、禁止主从延迟的从的副本切主  6、一主多从   7、最小可用从库的配置不能太大，否则挂了一个从库就不可用了



1. **不要使用producer.send(msg)（无回调，发出就不管了），而要使用producer.send(msg, callback)。**
2. 设置acks = all。acks是Producer的一个参数，代表了你对“已提交”消息的定义。如果设置成all，则表明所有副本Broker都要接收到消息，该消息才算是“已提交”。这是最高等级的“已提交”定义。
3. 设置retries为一个较大的值。这里的retries同样是Producer的参数，对应前面提到的Producer自动重试。当出现网络的瞬时抖动时，消息发送可能会失败，此时配置了retries > 0的Producer能够自动重试消息发送，避免消息丢失。
4. 设置unclean.leader.election.enable = false。这是Broker端的参数，它控制的是哪些Broker有资格竞选分区的Leader。如果一个Broker落后原先的Leader太多，那么它一旦成为新的Leader，必然会造成消息的丢失。故一般都要将该参数设置成false，即不允许这种情况的发生。
5. 设置replication.factor >= 3。这也是Broker端的参数。其实这里想表述的是，最好将消息多保存几份，毕竟目前防止消息丢失的主要机制就是冗余。
6. 设置min.insync.replicas > 1。这依然是Broker端参数，控制的是消息至少要被写入到多少个副本才算是“已提交”。设置成大于1可以提升消息持久性。在实际环境中千万不要使用默认值1。
7. 确保replication.factor > min.insync.replicas。如果两者相等，那么只要有一个副本挂机，整个分区就无法正常工作了。我们不仅要改善消息的持久性，防止数据丢失，还要在不降低可用性的基础上完成。推荐设置成replication.factor = min.insync.replicas + 1。
8. **确保消息消费完成再提交。Consumer端有个参数enable.auto.commit，最好把它设置成false，并采用手动提交位移的方式。就像前面说的，这对于单Consumer多线程处理的场景而言是至关重要的。维持先消费消息（阅读），再更新位移（书签）的顺序**

### 六.拦截器

![image-20211025180015584](/Users/derfect/Library/Application Support/typora-user-images/image-20211025180015584.png)

### 七.生产者tcp

**问1：kafka生产者客户端如何与broker建立链接?**

**答1：**客户端初始化时，与bootStrap.servers中配置broker创建链接 -> 从broker获取元信息，建立与所有broker链接 -> 定时获取元信息，更新broker链接->发送后，broker找不到主题，更新broker链接 ->发送前，找不到broker，获取元信息，更新broker链接->关闭：1、手动关闭 2、无流量自动关闭。





1. KafkaProducer实例创建时启动Sender线程，从而创建与bootstrap.servers中所有Broker的TCP连接。
2. KafkaProducer实例首次更新元数据信息之后，还会再次创建与集群中所有Broker的TCP连接。
3. 如果Producer端发送消息到某台Broker时发现没有与该Broker的TCP连接，那么也会立即创建连接。
4. 如果设置Producer端connections.max.idle.ms参数大于0，则步骤1中创建的TCP连接会被自动关闭；如果设置该参数=-1，那么步骤1中创建的TCP连接将无法被关闭，从而成为“僵尸”连接

### 八.可靠性

**问1：kafka如何提供精确一次的数据发送？**

**答1：**kafka可提供最多一次、至少一次（默认）、精确一次的数据发送，可以使用幂等producer（单分区、单会话）或者事务producer（跨分区、跨会话）来保证数据精确一次的发送。



- 最多一次（at most once）：消息可能会丢失，但绝不会被重复发送。
- 至少一次（at least once）：消息不会丢失，但有可能被重复发送。 （默认）
- 精确一次（exactly once）：消息不会丢失，也不会被重复发送。

<img src="/Users/derfect/Library/Application Support/typora-user-images/image-20211028212636626.png?imageView/2/w/619/q/90" alt="image-20211028212636626" style="float:left;" width = "600" height = "300" />

幂等性Producer：enable.idempotence被设置成true后，Producer自动升级成幂等性Producer。在Broker端多保存一些字段，当Producer发送了具有相同字段值的消息后，可以在后台默默地把它们“丢弃”掉。

事务型Producer能够保证将消息原子性地写入到多个分区中。这批消息要么全部写入成功，要么全部失败。实际上即使写入失败，Kafka也会把它们写入到底层的日志中，也就是说Consumer还是会看到这些消息。

因此在Consumer端，读取事务型Producer发送的消息也是需要一些变更的。设置isolation.level参数的值：

1. read_uncommitted：这是默认值，表明Consumer能够读取到Kafka写入的任何消息。
2. read_committed：表明Consumer只会读取事务型Producer成功提交事务写入的消息。当然，它也能看到非事务型Producer写入的所有消息。

### 九.消费组

**问1：何时会发生reblance？**

**答1：**1、消费者数目改变  2、分区数目改变 3、消费组订阅的主题数改变。Rebalance过慢，而且会stop the world。

补充1、一个消费组由一个group id来标识

### 十、位移主题

**问1：Kafka2.0如何保存位移？**

**答1**：使用位移主题，格式为《消费组，主题，分区：位移》，第一个消费者启动时，创建位移主题。

Consumer的位移管理机制将Consumer的位移数据作为一条条普通的Kafka消息，提交到__consumer_offsets中。可以这么说，__consumer_offsets的主要作用是保存Kafka消费者的位移信息。

Kafka使用**Compact策略**来删除位移主题中的过期消息，避免该主题无限期膨胀。对于同一个Key的两条消息M1和M2，如果M1的发送时间早于M2，那么M1就是过期消息。Compact的过程就是扫描日志的所有消息，剔除那些过期的消息，然后把剩下的消息整理在一起。

<img src="/Users/derfect/Library/Application Support/typora-user-images/image-20211103231205489.png?imageView/2/w/619/q/90" alt="image-20211103231205489" style="float:left;" width = "600" height = "300" />

### 十一、reblance

**问1：reblance有什么问题？**

**答1**：影响consumer写入tps，消费者多reblance时间长，reblance重新分配所有分片，效率低（而不是无人消费的分片）

**问2：如何避免非必要reblance？**

**答2**：1、避免消息处理时间过长，导致误判（踢出长时间未消费的消费者）  2、防止心跳慢，导致误判（踢出一定时间内未收到其心跳的消费者）3、具体调高心跳检测判断时间阈值，提高consumer发送心跳频率、提高最大消费时间阈值、特别注意consumer GC问题

### 十二、提交位移



**问1：消费者提交位移的方式有哪些？**

**答1**：根据参数设置分为：自动提交、手动提交。手动提交根据方法分为：同步提交、异步提交

**问2：何时会出现commitFailedException？**

**答2**：消费者提交位移出现异常，常见的情况通常是消费时间超过配置最大时间 

**问3：如何避免CommitFailedException？**

**答3**：提高消费速度、降低最大消费时间配置、降低单次消费消息数目配置

### 十三、消费者tcp

**问1：消费者创建tcp链接的过程？**

**答1**：第一次调用poll时->链接流量最小的broker，获取元信息->链接自己的coordinator，获取自己应该消费哪些分区，在哪些broker上->连接这些broker

**问2：消费者何时关闭tcp？**

**答2**：1、手动调close 2、手动kill  3、自动关闭：根据配置，关闭长时间无流量。

### 十四、kafka副本

**问1：为什么kafka不允许读取追随者副本，像mysql？**

**答1**：1、快速读取，省却了同步副本（领导->追随->消费）的流程   2、避免了主从延迟的问题（单调读）

**问2：kafka如何判断，追随者副本是同步的，可以替换成领导者（在ISR集合中）？**

**答2**：ISR（In-sync Replicas）一个副本集合，kafka认定这个集合中的副本是同步的，包括leader副本，并踢出follow副本中写入速度持续慢于leader的那些副本（慢多少s是个配置值）

**问3：ISR中无follower副本，leader挂了怎么办**

**答3**：有配置可以，控制是否进行有延迟的领导者选举，建议关闭（Unclean leader election）。CAP中一致性、可用性的矛盾，还有一个是分区容错性。

### 十五、broker端请求处理

**问1：broker端如何处理请求？**

**答1**：reactor模式，统一接收请求，然后分发给各个处理线程。优点对比：单线程顺序处理：吞吐差。分请求多线程处理：开销大。

**问2：broker端如何使用reactor模式？**

**答2**：接收请求给到socketSever（reactor），其中的acceptor线程进行请求分发。网络线程池接收信息->共享请求队列->io线程池处理信息->（purgatory线程：缓存延时请求，比如等待其他副本同步后才能ack）->响应队列（每个网络线程各一个）->网络线程池返回响应。  注：网络线程池和io线程池的大小可以设置。

![image-20221113200655054](/Users/derfect/Library/Application Support/typora-user-images/image-20221113200655054.png)

早期控制类请求（切主、停止复制等）和数据类请求是共享处理流程的，后来为了提高控制类请求的优先级（防止排队），增加了一套reactor模式专门处理控制信息。

### 十六、重平衡流程

**问1：重平衡流程是什么样的？**

**答1：**重平衡时，coordinator发送重平衡通知给组内全部消费者->consumer重新申请入组(JoinGroup流程)，并通知coordinator自己订阅的主题信息->coordinator将全部信息发送给leader consumer（随机选取），leader进行分配规则制定->consumer们发送syncGroup请求给coordinator（leader同时发送分配方案）->coordinator在syncGroup响应中，返回分配结果

![image-20221113205745545](/Users/derfect/Library/Application Support/typora-user-images/image-20221113205745545.png)

### 十七、控制器

**问1：控制器的职责？**

**答1**：在zk的帮助下，协调整个集群。主要职责包括：主题管理、分区重分配、领导者重选举、broker集群管理（增、删）、数据服务（同步数据给其他broker）

**问2：控制器的failover？**

**答2**：只能有一个broker成为控制器，当这个控制器broker宕机时，通过zk检测到，其他broker开始竞选，在zk中完成新的控制器注册。

**问3：控制器的实现机制？**

**答3**：避免了多线程的抢占资源，将状态变更的动作都通过事件处理线程+队列的队列形式处理。

![image-20221113213626766](/Users/derfect/Library/Application Support/typora-user-images/image-20221113213626766.png)

### 十八、高水位

**问1：水位HW的作用是什么？**

**答1**：水位代表ISR集合中，全部副本中最小的LEO（Log End Offset），代表所有的ISR副本都已经收到水位所标注的消息。只有水位下的数据才能被读走。

**问2：follower副本宕机恢复后，为什么要做数据如何保障和leader的数据一致性？**

**答2**：恢复后使用自己本地存储的leader epoch版本A读取leader数据。此时，如果leader最新的epoch版本是A，则返回leader的LEO，follower副本根据leader的LEO进行数据截断。此时，如果leader最新的epoch版本是B，A版本下一个版本的起始offset（等于A版本的末尾offset）进行数据截断。  截断后重新进行数据同步。

**问3：为什么leader epoch能保障数据一致性？**

**答3**：使用epoch，可以在副本宕机之后，找到宕机之前的所follow的leader进行数据LEO比对。如果不使用epoch，期间发生了主从切换，则新leader可能会有延迟导致的数据丢失，再加上producer新生产的数据，即使LEO一致，主从数据也不一致。

**问4：HW和LEO更新的流程？**

**答4**：leader broker中存在leader副本（LEO+HW）和follower副本的LEO，follower broker只有自己的LEO。写入过程如下：producer生产->leader 更新LEO->follower更新LEO->leader更新HW->follower更新HW。