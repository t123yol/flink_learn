package kafka

import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema
import org.apache.flink.streaming.api.scala._


object ReadKafkaSource {
  def main(args: Array[String]): Unit = {
    //创建执行环境
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    //定义kafka数据源
    val source =  KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")//定义监听哪个主机的端口号，注：需要先将zookeeper和kafka进程启动，
      .setTopics("clicks")//订阅kafka的主题，注：该主题必须以存在，如果使用kafka-console-producer.sh --broker-list chenzepeng5:9092 --topic clicks，来创建主题需要先输入一些数据，以激活该主题
      .setGroupId("consumer-group")//消费者组
      .setStartingOffsets(OffsetsInitializer.earliest)//从最早的偏移量开始
      .setDeserializer(KafkaRecordDeserializationSchema.valueOnly(new SimpleStringSchema())) //指定反序列化器，且只反序列化消息的value部分
      .build()
    // 创建 DataStream 读取 Kafka 数据
    //fromSource 方法是 Flink 中用于从外部数据源创建流式作业的常用方式。
    //其中source也被定义为Kafka 数据源
    // watermarkStrategy 用于指定如何为流中的事件生成 水印。水印是 Flink 用来处理乱序事件的机制。乱序事件意味着数据到达的顺序可能与实际发生的顺序不一致，水印帮助 Flink 在乱序情况下仍能正确处理时间窗口。
    //这个在后面讲水位线会讲到， WatermarkStrategy.noWatermarks()表示不进行时间乱序处理
    //"Kafka Source"：Flink 算子名称，用于监控、调试该 Kafka 数据源操作
    val stream: DataStream[String] = env.fromSource(source, WatermarkStrategy.noWatermarks(), "KafkaSource")

    stream.print()

    env.execute("kafka")
  }
}
