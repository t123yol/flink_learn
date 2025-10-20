package sink
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.restartstrategy.RestartStrategies
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.time.Time
import org.apache.flink.connector.kafka.sink.{KafkaRecordSerializationSchema, KafkaSink}
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.GlobalWindows
import org.apache.flink.streaming.api.windowing.triggers.CountTrigger
import practise.student
object KafkaToKafka {
  def main(args: Array[String]): Unit = {
    //创建执行环境
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
      3, // 尝试重启的次数
      Time.seconds(10) // 重启之间的间隔
    ))
    env.setParallelism(1)
    //定义kafka数据源
    val source =  KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")//定义监听哪个主机的端口号，注：需要先将zookeeper和kafka进程启动，
      .setTopics("order")//订阅kafka的主题，注：该主题必须以存在，如果使用kafka-console-producer.sh --broker-list chenzepeng5:9092 --topic ok，来创建主题需要先输入一些数据，以激活该主题
      .setGroupId("console-consumer-45701")//消费者组
      .setStartingOffsets(OffsetsInitializer.earliest)//从最早的偏移量开始
      .setDeserializer(KafkaRecordDeserializationSchema.valueOnly(new SimpleStringSchema())) //指定反序列化器，且只反序列化消息的value部分
      .build()

    val sink = KafkaSink.builder()
      .setBootstrapServers("chenzepeng5:9092")//指定 Kafka 服务器的地址。
      .setRecordSerializer(//配置 Kafka
        // 消息的序列化器，用于定义如何将 Flink 流中的数据转换为 Kafka 消息。
        KafkaRecordSerializationSchema.builder()//创建 Kafka 消息序列化器的构建器。
          .setTopic("ok")//设置将 Kafka 消息发送到 flink 主题。
          .setValueSerializationSchema(new SimpleStringSchema())//设置消息的值序列化为字符串，即流中的每条数据将被转化为字符串并发送到 Kafka。
          .build()
      ).build()

    val stream = env.fromSource(source, WatermarkStrategy.noWatermarks(), "KafkaSource")
    stream.print()

    env.execute()
  }
}
