package Two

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
case class PC01(id:Long,status:Int,final_total_amount:Double,start_time:Long,operate_time:Long)
object PC01 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")


    val refund = OutputTag[(Long,Double)]("refund")
    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()
    val dataStream = data
      .filter(data =>{data.length >4 && data.startsWith("I") && !data.contains("id")})
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        PC01(arr(6).toLong,arr(5).toInt,arr(4).toDouble,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(11)).getTime,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(12)).getTime)
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[PC01](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[PC01] {
        override def extractTimestamp(t: PC01, l: Long): Long = if(t.start_time > t.operate_time) t.status else t.operate_time
      }))
      .process(new ProcessFunction[PC01,(Long,Double)] {
        override def processElement(i: PC01, context: ProcessFunction[PC01, (Long, Double)]#Context, collector: Collector[(Long, Double)]): Unit = {
          if(i.status == 1006){
            context.output(refund,(i.id,i.final_total_amount))
          }
          if(i.status !=  1005 && i.status != 1006 && i.status != 1003){
            collector.collect((i.id,i.final_total_amount))
          }
        }
      })

    val totalproduce = dataStream
      .map(data =>data._2)
      .keyBy(_=> true)
      .sum(0)

      totalproduce.addSink(new RedisSink[Double](redis,new redis1("totalprice")))
    totalproduce.print()
    val refund1 = dataStream
      .keyBy(_._1)
      .sum(1)
      .map(data => data._2)
      .addSink(new RedisSink[Double](redis,new redis1("totalrefundordercount")))

    env.execute()
  }

  class redis1(key:String) extends RedisMapper[Double] {
    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: Double): String = key

    override def getValueFromData(t: Double): String = t.toString
  }
}
