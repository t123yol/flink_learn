package sink

import BoundedData.Event
import kafka.ClickSource
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.base.DeliveryGuarantee
import org.apache.flink.connector.kafka.sink.{KafkaRecordSerializationSchema, KafkaSink}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaProducer

object SinkToKafka {
  def main(args: Array[String]): Unit = {
    val env =  StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    //读取文件数据
    val stream = env.readTextFile("input/clicks.txt")
//读取自定义数据源，检查是否能够持续传输数据，且kafka端能接受
    val stream1 = env.addSource(new ClickSource)
    //定义kafka写入规则
    val sink = KafkaSink.builder()
      .setBootstrapServers("chenzepeng5:9092")//指定 Kafka 服务器的地址。
      .setRecordSerializer(//配置 Kafka 消息的序列化器，用于定义如何将 Flink 流中的数据转换为 Kafka 消息。
        KafkaRecordSerializationSchema.builder()//创建 Kafka 消息序列化器的构建器。
        .setTopic("clicks")//设置将 Kafka 消息发送到 clicks 主题。
        .setValueSerializationSchema(new SimpleStringSchema())//设置消息的值序列化为字符串，即流中的每条数据将被转化为字符串并发送到 Kafka。
        .build()
      )
      //.setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
      //指定数据投递的语义为至少一次（AT_LEAST_ONCE），保证每条消息至少会被发送一次。
      .build()
stream.sinkTo(sink)
    //clickhouse的许多数据属于泛型Event，需要转换为字符串类型才能输出
    stream1
      .map(event => s"${event.user},${event.url},${event.timestamp}") // 将 Event 转换为字符串
      .sinkTo(sink) // 将数据写入 Kafka

    println("ok")
    //kafka-console-consumer.sh --bootstrap-server chenzepeng5:9092 --topic clicks
    env.execute()
  }
}
