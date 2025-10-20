package time


import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}
import org.apache.flink.util.Collector

import java.text.SimpleDateFormat
import java.time.Duration
case class PC01(id:Long,final_total_amount:Double,order_status:Int,user_id:Long,create_time:Long,operate_time:Long)
object PC10 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("console-consumer-80051")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")
    data.print()
    val refund = OutputTag[(Long,Double)]("refund")
    val dataStream = data
      .filter(data => data.startsWith("I") && data.length>4 && !data.contains("id"))
      .map(data =>{
        val arr = data.split(",")
        for(i<- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        PC01(arr(1).toLong,arr(4).toDouble,arr(5).toInt,arr(6).toLong,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(11)).getTime,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(12)).getTime)
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[PC01](Duration.ofSeconds(5))
        .withTimestampAssigner(new SerializableTimestampAssigner[PC01] {
          override def extractTimestamp(t: PC01, l: Long): Long = if(t.create_time>t.operate_time)t.create_time else  t.operate_time
        }))
      .process(new ProcessFunction[PC01,(Long,Int,Double)] {
        override def processElement(i: PC01, context: ProcessFunction[PC01, (Long, Int,Double)]#Context, collector: Collector[(Long, Int,Double)]): Unit = {
          if(i.order_status == 1006){
            context.output(refund,(i.user_id,i.final_total_amount))
          }else{
            collector.collect((i.id,i.order_status,i.final_total_amount))
          }
        }
      })

    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()
    val totalprice = dataStream
      .filter(data=> data._2 != 1003 && data._2 != 1005)
      .keyBy(_._1)
      .sum(2)
      .map(_._3.toString)

    totalprice.addSink(new RedisSink[String](redis,new redis1("totalprice")))


    val refund1 = dataStream
      .getSideOutput(refund)
      .keyBy(_._1)
      .sum(1)
      .map(_._2.toString)

    refund1.addSink(new RedisSink[String](redis,new redis1("totalrefundordercount")))
    refund1.print()
    env.execute()
  }
  class redis1(key:String) extends RedisMapper[String] {
    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: String): String = key

    override def getValueFromData(t: String): String = t
  }

}
