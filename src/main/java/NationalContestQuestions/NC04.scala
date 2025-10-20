package NationalContestQuestions

import NationalContestQuestions.NC02.MyredisMapper
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig

import java.text.SimpleDateFormat
//9
case  class NC04(id:Int,machine_id:Int,num:Int,wait_time:Long,start_time:Long,cod_end_time:Long,cycle_time:Long,end:Long,totalout:Int,state:Int)
object NC04 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("producerecord")
      .setGroupId("console-consumer-72138")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")


    //  val data = env.readTextFile("input/ok.txt")

    val dataStream = data
      .filter(data=>data.length >4)
      .map(data => {
        val arr = data.split(",")
        for(i <- 0 to arr.length-1 ){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        NC04(arr(0).toInt,arr(1).toInt,arr(2).toInt,StringToTime(arr(3)),StringToTime(arr(4)),StringToTime(arr(5)),arr(6).toLong,StringToTime(arr(7)),arr(8).toInt,arr(9).toInt)
      })

    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").build()
     val result = dataStream.assignAscendingTimestamps(_.start_time)
      .filter(data=>data.state == 1)
      .map(data=>(data.id,1))
      .keyBy(_._1)
      .window(TumblingEventTimeWindows.of(Time.minutes(5)))
       .sum(1)
       .map(_._2)

       result.addSink(new RedisSink[Int](redis,new MyredisMapper("totalproduce")))

    result.print()
    env.execute()

  }


  def StringToTime(string: String):Long={
    val a = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(string).getTime
    a
  }
}
