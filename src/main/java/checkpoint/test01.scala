package checkpoint

import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend
import org.apache.flink.runtime.state.storage.FileSystemCheckpointStorage
import org.apache.flink.streaming.api.CheckpointingMode
import org.apache.flink.streaming.api.environment.CheckpointConfig.ExternalizedCheckpointCleanup
import org.apache.flink.streaming.api.scala.StreamExecutionEnvironment

object test01 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
    //启用状态后端，将状态储存在本地磁盘里，注：需要配置好checkPoint,并启动checkpoint功能,因为状态存储依赖于checkPoint
    env.setStateBackend(new EmbeddedRocksDBStateBackend())


    //设置检查点，必须设置setCheckpointStorage，否则就依然是存在内存里，checkPoint会启用，但运行失败后，没有存档
    env.enableCheckpointing(5000)//设置检查点的周期5秒，即每5秒生成一个当前状态的存档，一旦flink运行失败了，就可以从最近一次存档进行恢复，注:检查点所设置的周期越短，容错性越强，运行效率越差
    //进行更多配置
    val config = env.getCheckpointConfig
    //EXACTLY_ONCE（只处理一次），会给已经处理成功的数据安排唯一编号，如果某次数据处理失败，则会回退到最近一次处理成功的数据那里，重新处理数据
    //at-least-once（至少一次），一旦数据处理失败，则会回退到最近一次存档，然后重新处理数据
    config.setCheckpointingMode(CheckpointingMode.EXACTLY_ONCE)
    //设置两次成功的 checkpoint 之间至少要间隔 500 毫秒，注意这里是成功设置的checkPoint的间隔，理论上我们设置的每5秒生成一个当前状态的存档，但实际上会因为各种原因，导致无法做到每5秒生成一个当前状态的存档，
    //从而引发连锁的checkPint效应（即后续的某一时间段会连续且不间断的设置checkPoint）导致系统资源吃紧，因此需要设置checkPoint的冷却时间给系统一个缓冲。
    //一般会和下面的setCheckpointTimeout配合使用
    config.setMinPauseBetweenCheckpoints(500)
    //用于指定存档点的打包时间，如果超过这个时间，但检查点没有设置成功，则放弃该检查点
    config.setCheckpointTimeout(60000)
    //设置最大并发检查点数量（setMaxConcurrentCheckpoints），由于每个任务的处理进度不同，完全可能出 现后面的任务还没完成前一个检查点的保存、前面任务已经开始保存下一个检查点了。这个参
    //数就是限制同时进行的最大数量。注：如果设置了setMinPauseBetweenCheckpoints，那么setMaxConcurrentCheckpoints不会起作用，这里的意思因为前者的运行逻辑高于后者，导致运行时后者的运行逻辑完全不会触发
    config.setMaxConcurrentCheckpoints(1)
    //设置开启外部持久化存储（enableExternalizedCheckpoints），一般作业失败和取消时都不会删除检查点，后续需要自己手动删除
    //DELETE_ON_CANCELLATION：作业取消时删除检查点，作业失败时保留检查点
    //RETAIN_ON_CANCELLATION：作业取消的时候也会保留外部检查点。
    config.enableExternalizedCheckpoints(ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION)
    config.setCheckpointStorage("hdfs://chenzepeng5:8020/flink/checkPoint")
  }
}
