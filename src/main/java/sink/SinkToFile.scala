package sink
import BoundedData.Event
import org.apache.flink.api.common.serialization.SimpleStringEncoder
import org.apache.flink.core.fs.Path
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink
import org.apache.flink.streaming.api.scala._
object SinkToFile {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val stream = env.fromElements(Event("mary","./cart",1000L),
      Event("bob","./home",2000L),
      Event("bob","./home",3000L),
      Event("ai","./opt",4000L),
      Event("mary","./opt",5000L),
      Event("mary","./optid=1",6000L),
      Event("mary","./uta",3000L))
    //直接以文本形式分布式地写入到文件中,也就是创建文件输出的规则:以什么样的形式输出数据、输出到哪个地方、
    //输出的编码格式是什么，以及可选项（设置文件滚动策略，防止文件无限增长）
    //StreamingFileSink: 创建一个支持行格式输出的 StreamingFileSink，即文件按行写入。
    //forRowFormat(new Path("路径"), new SimpleStringEncoder[String]("UTF-8")):
    // 该方法要求数据输出到指定路径Path(outputPath) 和字符串编码器 SimpleStringEncoder[String]("UTF-8")。
    //build（），按照构建 StreamingFileSink，将文件写入指定路径并遵守上述滚动策略。
    val fileSink = StreamingFileSink.forRowFormat(new Path("./output"),new SimpleStringEncoder[String]("UTF-8")).build()
    //addSink(“处理规则”): 将处理后的流数据写入文件中，处理规则由之前写fliesink决定
    stream.map(_.toString).addSink(fileSink)

    env.execute()
  }
}
