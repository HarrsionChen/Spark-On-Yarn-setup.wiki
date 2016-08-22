Welcome to the Spark-On-Yarn-setup wiki!
# Spark On YARN 集群安装部署
Spark是UC Berkeley AMP lab所开源的类Hadoop MapReduce的通用的并行计算框架，Spark基于map reduce算法实现的分布式计算，拥有Hadoop MapReduce所具有的优点；但不同于MapReduce的是Job中间输出和结果可以保存在内存中，从而不再需要读写HDFS。Spark 官方提供了三种集群部署方案： Standalone, Mesos, YARN。本文主要讲述结合 YARN 的部署方案。
软件环境：
CentOS 6.5
Hadoop: 2.6.0
Spark: 1.6.2
## 0．写在前面
为了避免权限问题带来不必要的麻烦，本例中的演示均为非 root 权限；为了方便后续主机之间文件传输方便，在所有的主机上为spark环境部署单独建立用户（本例中用户名为hongbang，用户的添加可以参考网络教程，为使用方便，建议密码的设立也统一一下）；将环境统一部署到/home/hongbang/workspace/spark下；
规范：
名称：本文中案例实施时，slave写成了slaver，但是文档中除了图片展示以外都改成slave.
## 1. 环境准备
修改主机名
我们将搭建1个master，2个slave的集群方案。首先修改主机名vi /etc/sysconfig/network，在master上修改为master，其中一个slave上修改为slave1，另一个同理。(注意，这个是Centos上修改方法，其它操作系统可能会有所不同，检验是否生效可以通过重启后输入hostname命令，查看主机名是否为我们更改后的名称)。
配置hosts
在每台主机上修改host文件
vi /etc/hosts

10.45.54.145      master
10.45.55.6        slave1
10.45.54.230      slave2
修改完成之后，在每台主机上重启网络
service network restart
配置之后ping一下用户名看是否生效
ping slave1
ping slave2
SSH 免密码登录
安装Openssh server（有的话就不需要）
sudo yum install openssh-server
在所有机器上都生成私钥和公钥
ssh-keygen -t rsa   #一路回车
需要让机器间都能相互访问，就把每个机子上的id_rsa.pub发给master节点，传输公钥可以用scp来传输。
scp ~/.ssh/id_rsa.pub hongbang@master:~/.ssh/id_rsa.pub.slave1
在master上，将所有公钥加到用于认证的公钥文件authorized_keys中
cat ~/.ssh/id_rsa.pub* >> ~/.ssh/authorized_keys
将公钥文件authorized_keys分发给每台slave
scp ~/.ssh/authorized_keys hongbang@slave1:~/.ssh/
scp ~/.ssh/authorized_keys hongbang@slave2:~/.ssh/

在每台机子上验证SSH无密码通信
ssh master
ssh slave1
ssh slave2
如果登陆测试不成功，则可能需要修改文件authorized_keys的权限（权限的设置非常重要，因为不安全的设置安全设置,会让你不能使用RSA功能 ）
chmod 600 ~/.ssh/authorized_keys
安装 Java
从官网下载最新版 Java 就可以，Spark官方说明 Java 只要是6以上的版本都可以，本例中用的是 jdk1.8.0_91.如果之前有安装过jdk，可以省略这一步。安装流程可以参考网络教程。
安装 Scala
Spark官方要求 Scala 版本为 2.10.x，注意不要下错版本，我这里下了 2.11.6。(官方网站下站速度kb级别，这里提供我上传一份到百度网盘，以供下载。链接：http://pan.baidu.com/s/1pKV23fd 密码：p83t)
同样我们在~/workspace/spark中解压
tar -zxvf scala-2.11.6.tgz
再次修改环境变量sudo vi /etc/profile，添加以下内容：
export SCALA_HOME=/home/hongbang/workspace/spark/scala-2.11.6
export PATH=$PATH:$SCALA_HOME/bin
同样的方法使环境变量生效，并验证 scala 是否安装成功
$ source /etc/profile   #生效环境变量
$ scala -version        #如果打印出如下版本信息，则说明安装成功
Scala code runner version 2.11.6 -- Copyright 2002-2013, LAMP/EPFL
## 2.安装配置 Hadoop YARN
下载解压
从官网下载 hadoop2.6.0 版本。
同样我们在~/workspace/spark中解压
tar -zxvf hadoop-2.6.0.tar.gz
配置 Hadoop
cd ~/workspace/spark/hadoop-2.6.0/etc/hadoop进入hadoop配置目录，需要配置有以下7个文件：hadoop-env.sh，yarn-env.sh，slaves，core-site.xml，hdfs-site.xml，maprd-site.xml，yarn-site.xml
1.	在hadoop-env.sh中配置JAVA_HOME(一定要改一下啊)
# The java implementation to use.
export JAVA_HOME=/usr/lib/jvm/jdk1.8.0_91
2.	在yarn-env.sh中配置JAVA_HOME(这也一定要改一下啊)
# some Java parameters
export JAVA_HOME=/usr/lib/jvm/jdk1.8.0_91
3.	在slaves中配置slave节点的ip或者host，
slave1
slave2
4.	修改core-site.xml
<configuration>
    <property>
        <name>fs.defaultFS</name>
        <value>hdfs://master:9000/</value>
    </property>
    <property>
         <name>hadoop.tmp.dir</name>
         <value>file:/home/hongbang/workspace/spark/hadoop-2.6.0/tmp</value>
    </property>
</configuration>
5.	修改hdfs-site.xml
<configuration>
    <property>
        <name>dfs.namenode.secondary.http-address</name>
        <value>master:9001</value>
    </property>
    <property>
        <name>dfs.namenode.name.dir</name>
      <value>file:/home/hongbang/workspace/spark/hadoop-2.6.0/dfs/name</value>
    </property>
    <property>
        <name>dfs.datanode.data.dir</name>
        <value>file:/home/hongbang/workspace/spark/hadoop-2.6.0/dfs/data</value>
    </property>
<property>
         <name>hadoop.tmp.dir</name>
         <value>/home/hongbang/workspace/spark/hadoop-2.6.0/tmp</value>
    </property>
    <property>
        <name>dfs.replication</name>
        <value>3</value>
    </property>
</configuration>
6.	修改mapred-site.xml
<configuration>
    <property>
        <name>mapreduce.framework.name</name>
        <value>yarn</value>
    </property>
</configuration>
7.	修改yarn-site.xml
<configuration>
    <property>
        <name>yarn.nodemanager.aux-services</name>
        <value>mapreduce_shuffle</value>
    </property>
    <property>
        <name>yarn.nodemanager.aux-services.mapreduce.shuffle.class</name>
        <value>org.apache.hadoop.mapred.ShuffleHandler</value>
    </property>
    <property>
        <name>yarn.resourcemanager.address</name>
        <value>master:8032</value>
    </property>
    <property>
        <name>yarn.resourcemanager.scheduler.address</name>
        <value>master:8030</value>
    </property>
    <property>
        <name>yarn.resourcemanager.resource-tracker.address</name>
        <value>master:8035</value>
    </property>
    <property>
        <name>yarn.resourcemanager.admin.address</name>
        <value>master:8033</value>
    </property>
    <property>
        <name>yarn.resourcemanager.webapp.address</name>
        <value>master:8088</value>
    </property>
</configuration>
将配置好的hadoop-2.6.0文件夹分发给所有slaves吧
scp -r ~/workspace/hadoop-2.6.0 hongbang@slave1:~/workspace/spark/
scp -r ~/workspace/hadoop-2.6.0 hongbang@slave2:~/workspace/spark/
启动 Hadoop
在 master 上执行以下操作，就可以启动 hadoop 了。
cd ~/workspace/spark/hadoop-2.6.0     #进入hadoop目录
bin/hadoop namenode -format     #格式化namenode
sbin/start-dfs.sh                #启动dfs 
sbin/start-yarn.sh               #启动yarn
验证 Hadoop 是否安装成功
可以通过jps命令查看各个节点启动的进程是否正常。在 master 上应该有以下几个进程：
$ jps  #run on master
3407 SecondaryNameNode
3218 NameNode
3552 ResourceManager
3910 Jps
在每个slave上应该有以下几个进程：
$ jps   #run on slaves
2072 NodeManager
2213 Jps
1962 DataNode
或者在浏览器中输入 http://master:8088 (浏览器主机非master，通过ip访问)，应该有 hadoop 的管理界面出来了，并能看到 slave1 和 slave2 节点。如果又发现缺少进程未启动，请到logs下查看详情，并结合情况上网查询解决方案。
 
## 3.Spark安装
下载解压
进入官方下载地址下载Spark。我下载的是 spark-1.6.2-bin-hadoop2.6.tgz
在~/workspace/spark目录下解压
tar -zxvf spark-1.6.2-bin-hadoop2.4.tgz
mv spark-1.6.2-bin-hadoop2.4 spark-1.6.2    #原来的文件名太长了，修改下
配置 Spark
cd ~/workspace/spark/spark-1.6.2/conf    #进入spark配置目录
cp spark-env.sh.template spark-env.sh   #从配置模板复制
vi spark-env.sh     #添加配置内容
在spark-env.sh末尾添加以下内容（这是我的配置，你可以自行修改）：
export SCALA_HOME=/home/hongbang/workspace/spark/scala-2.11.6
export JAVA_HOME=/usr/lib/jvm/jdk1.8.0_91
export HADOOP_HOME=/home/hongbang/workspace/spark/hadoop-2.6.0
export HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
SPARK_MASTER_IP=master
SPARK_LOCAL_DIRS=/home/hongbang/workspace/spark/spark-1.6.2
SPARK_DRIVER_MEMORY=1G
注：在设置Worker进程的CPU个数和内存大小，要注意机器的实际硬件条件，如果配置的超过当前Worker节点的硬件条件，Worker进程会启动失败。
单机版
跳过下面修改slave.template文件与传送文件的步骤，启动spark，可以看到单机版默认使用master主机作为worker.
集群版
vi slaves在slaves文件下填上slave主机名：
cp slaves.template slaves 
vi slaves
slave1
slave2
查看master主机8080端口占用情况：在root权限下通过命令查看使用该端口的应用程序：
netstat  -apn | grep 8080
如果显示被其他进程占用，则需要更改spark的web-ui端口，如果没有，请跳过这步。
vi sbin/start-master.sh
-----SPARK_MASTER_WEBUI_PORT=8080 我这里改成了9090 读者可根据自身情况更改
将配置好的spark-1.6.2文件夹分发给所有slaves吧
scp -r ~/workspace/spark/spark-1.6.2 hongbang@slave1:~/workspace/spark
scp -r ~/workspace/spark/spark-1.6.2 hongbang@slave2:~/workspace/spark
启动Spark
sbin/start-all.sh
验证 Spark 是否安装成功
用jps检查，在 master 上应该有以下几个进程：
$ jps
7949 Jps
7328 SecondaryNameNode
7805 Master
7137 NameNode
7475 ResourceManager
在 slave 上应该有以下几个进程：
$jps
3132 DataNode
3759 Worker
3858 Jps
3231 NodeManager
进入Spark的Web管理页面： http://master:9090（注意端口号）
 
## 4.基础运维常用命令集与介绍
Hadoop启动
在hadoop的配置没有更改的情况下，可以跳过Namenode格式化步骤。start-dfs.sh 启动hadoop dfs
start-yarn.sh  启动hadoop yarn
cd ~/workspace/spark/hadoop-2.6.0     #进入hadoop目录
bin/hadoop namenode -format     #格式化namenode
sbin/start-dfs.sh                #启动dfs 
sbin/start-yarn.sh               #启动yarn
Spark启动
cd ~/workspace/spark/spark-1.6.2     #进入spark目录
sbin/start-all.sh
## 5.配置优化
Spark开发中，具体采用什么调优方法去优化性能，需要根据具体算法和实现而定，适合某个问题的方法不一定就适合其他问题。以下仅列出部分调优经验，更多的调优方法可以参考官方文档中的 Configuration 和 Tuning 部分。
配置项的使用
根据不同问题，调整不同的配置项参数，是比较基本的调优方案。配置项可以在脚本文件中添加，也可以在代码中添加。如果是在代码中添加，则需要在 SparkContext 定义之前进行配置项的修改，例如：
	System.setProperty("spark.akka.frameSize", "100")
val sc = new SparkContext(args(0), "SparkSR")
其中每一个配置项的修改都通过setProerty来实现。下面介绍几个比较重要的配置项。
spark.akka.frameSize: 控制Spark中通信消息的最大容量 （如 task 的输出结果），默认为10M。当处理大数据时，task 的输出可能会大于这个值，需要根据实际数据设置一个更高的值。如果是这个值不够大而产生的错误，可以从 worker的日志 中进行排查。通常 worker 上的任务失败后，master 的运行日志上出现”Lost TID: “的提示，可通过查看失败的 worker 的日志文件($SPARK_HOME/worker/下面的log文件) 中记录的任务的 Serialized size of result 是否超过10M来确定。
spark.storage.memoryFraction: 控制用于 Spark 缓存的 Java 堆空间，默认值是0.67，即 2/3 的 Java 堆空间用于 Spark 的缓存。如果任务的计算过程中需要用到较多的内存，而 RDD 所需内存较少，可以调低这个值，以减少计算过程中因为内存不足而产生的 GC 过程。在调优过程中我们发现，GC 过多是导致任务运行时间较长的一个常见原因。如果任务运行较慢，想确定是否是GC太多导致的，可以在 spark-env.sh 中设置 JAVA_OPTS 参数以打印 GC 的相关信息，设置如下：
JAVA_OPTS=" -verbose:gc -XX:+PrintGCDetails -XX:+PrintGCTimeStamps"
这样如果有GC发生，就可以在master和work的日志上看到。
spark.default.parallelism: 控制Spark中的分布式shuffle过程默认使用的task数量，默认为8个。如果不做调整，数据量大时，就容易运行时间很长，甚至是出Exception，因为8个task无法handle那么多的数据。 注意这个值也不是说设置得越大越好。
spark.local.dir：Spark 运行时的临时目录，例如 map 的输出文件，保存在磁盘的 RDD 等都保存在这里。默认是 /tmp 这个目录，而一开始我们搭建的小集群上 /tmp 这个目录的空间只有2G，大数据量跑起来就出 Exception （”No space left on device”）了。
Broadcast 变量
Spark 所支持的两种共享变量 (shared variables) 的一种，主要用于共享分布式计算过程中各个 task 都会用到的只读变量，broadcast 变量只会在每台计算机器上保存一份，而不会每个task都传递一份，节省空间，效率也高。Spark 的HadoopRDD 的 实现 中，就采用 broadcast 进行 Hadoop JobConf 的传输。官方文档的说法 是当task的大小大于20k时，就可以考虑用 broadcast 进行优化。
在我们的实现中，权重矩阵是一个 100 * 1000000 的Float矩阵，Spark 默认进行压缩后大约是400M左右，由于梯度计算时每个样本都需要跟整个权重矩阵进行计算，因此权重矩阵的传输我们通过 broadcast 实现。而由于权重矩阵在每次迭代后都会更新，因此在每次迭代后都会重新 broadcast 一次。每次 worker 读取 broadcast 的时间短则几秒，长则二三十秒，相比序列化传参的方式，要快得多。但是这种实现也不完美，因为每次迭代所传输的 broadcast 变量都会保存在 worker 的内存中，直至内存不够用，spark 才会把旧的 broadcast 变量释放掉，不能提前release掉。
Accumulator 变量
另外一种 Spark 所支持的共享变量。accumulator 支持在 worker 端进行对其累加操作 +=，但不能读取数据，类似 hadoop 中的counter，但其除了支持 Int 和 Double 类型外，用户还可以自定义类型，只要该类实现相应接口即可。此外，它还支持 type A += type B，即累加结果的类型和累加的值的类型无须一致。
在解决权重更新的问题时，accumulator 是我们尝试过的一种方式，即在 driver 程序中定义一个保存权重矩阵的 accumulator ，然后 worker 计算的梯度直接通过 += 操作，更新该 accumulator 。但尝试没有成功，在不停的 GC 之后，还没到 worker 执行代码的阶段，程序就挂了。
Reduce 和 ReduceByKey
reduce 是 Action 操作，reduceByKey 是 Transformation 操作。
reduce 是一种聚合操作，可以把各个 task 的结果汇集到 master 节点，执行自定义的 function 操作。reduce的实现做了优化，可以把同一个task内的结果先在本地执行聚合function，再把结果传给master节点执行聚合操作。但由于始终还是要汇总到master节点，且reduce会把接收到的数据保存到内存直到所有task都完成为止，因此当task很多，task的结果数据又比较大时，master容易造成性能瓶颈。
reduceByKey 也是聚合操作，是根据key聚合对应的value。同样的，在每一个mapper把数据发送给reducer前，会在mapper本地先进行merge，类似mapreduce中的combiner。跟reduce不同的是，reduceByKey不是把数据汇集到master节点，是分布式进行的，因此不会存在reduce那样的性能瓶颈。
在我们的softmax regression算法的实现中，需要对worker上计算的梯度进行累加，由于每个 DataPoint 的特征向量是稀疏向量，其计算所得的梯度矩阵也是稀疏的。故我们把稀疏矩阵按照 (列id，列向量) 的形式进行分发，再通过 reduceByKey 对这些 pair 进行聚合累加，得到梯度矩阵。
总结
当面对的数据规模较大时，调优是必经之路，尤其跟Spark打交道的主要是内存。开发过程中，尤其是性能调优时，Spark 的文档可能无法满足需求，特别是出现各种错误时，往往一头雾水，这时最好还是上 google group 上搜索或提问，他们的回复一般还是比较及时的，而且现在用Spark的人相比以前已经多了起来，你踩到的坑估计很多已经早被人踩过了。
