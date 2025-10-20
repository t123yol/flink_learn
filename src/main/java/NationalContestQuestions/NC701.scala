package NationalContestQuestions

import NationalContestQuestions.NC02.MyredisMapper
import NationalContestQuestions.NC04.StringToTime
import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig

import java.time.Duration

object NC701 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("console-consumer-74310")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")


    val dataStream = data
      .filter(data=>data.startsWith("I")&&data.length>4&& !data.contains("id"))
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        NC60(arr(1).toLong,arr(5).toInt,StringToTime(arr(11)),StringToTime(arr(12)))
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC60](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC60] {
        override def extractTimestamp(t: NC60, l: Long): Long = if(t.operate_time > t.create_time) t.operate_time else t.create_time
      }))
     .filter(data => data.order_status != 1003 && data.order_status != 1005 && data.order_status != 1006)
      .map(data =>(data.id,1))
      .keyBy(_ => true)
      .sum(1)
      .map(_._2)
    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").build()
    dataStream.addSink(new RedisSink[Int](redis,new MyredisMapper("totalcount")))



    env.execute()
  }
}
