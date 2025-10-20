package time

import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.connector.jdbc.JdbcSink
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}
import org.apache.flink.util.Collector

import java.text.SimpleDateFormat
case class PC402(machine_id:Long,state:String,start_time:Long)
object PC402 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("ChangeRecord")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")

    val dataStream = data
      .filter(data => {data.length >6 && data.startsWith("C")})
      .map(data =>{
        val arr = data.split("\"")
        for(i <- 0 to arr.length -1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "0"
          }
        }
        PC402(arr(2).toLong,arr(4),new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(5)).getTime)
      }).assignAscendingTimestamps(_.start_time)
      .map(data => (data.machine_id,data.state))
      .keyBy(_._1)
      .process(new KeyedProcessFunction[Long,(Long,String),(Long,String,Int,String)] {
        lazy val state = getRuntimeContext.getState(new ValueStateDescriptor[String]("state",classOf[String]))
        lazy val count = getRuntimeContext.getState(new ValueStateDescriptor[Int]("count",classOf[Int]))
        override def processElement(i: (Long, String), context: KeyedProcessFunction[Long, (Long, String), (Long, String, Int, String)]#Context, collector: Collector[(Long, String, Int, String)]): Unit = {
          val last = state.value()
          val cou = Option(count.value()).getOrElse(0)
          if(i._2 == "运行" && last != null && last != "运行"){
            state.update(i._2)
            count.update(cou+1)
          }else{
            state.update(i._2)
          }

          val time = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(System.currentTimeMillis())
          if(last != "运行" && last != null){
            collector.collect((i._1,last,cou,time))
            }
        }
      })



  }
}
