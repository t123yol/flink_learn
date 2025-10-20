package TwoNationalCompetition

import NationalContestQuestions.NC04.StringToTime

import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}
import org.apache.flink.util.Collector

import java.lang
import java.time.Duration
case class NC20(id:Long,order_status:Int,create_time:Long,operate_time:Long)
object NC20{
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
     // .setGroupId("console-consumer-33962")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")

    //val data = env.readTextFile("input/order_data.txt")

    val cancelrate = OutputTag[(Long,Int,Int)]("cancelrate")

    val refundcount = OutputTag[(Long,Int)]("refundcount")
    val dataStream = data
      .filter(data =>{data.startsWith("I") && !data.contains("id")&&data.length >4})
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length -1){
          arr(i) = arr(i).replace("\"","")
          if(arr(i) == ""){
            arr(i)  = null
          }
        }
       NC20(arr(1).toLong,arr(5).toInt,StringToTime(arr(11)),StringToTime(arr(12)))
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC20](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC20] {
        override def extractTimestamp(t: NC20, l: Long): Long = if(t.create_time> t.operate_time) t.create_time else  t.operate_time
      }))
      .process(new ProcessFunction[NC20,NC20] {
        override def processElement(i: NC20, context: ProcessFunction[NC20, NC20]#Context, collector: Collector[NC20]): Unit = {
          if(i.order_status == 1005){
            context.output(refundcount,(i.id,1))
          }else{
            collector.collect(i)
          }

          if(i.order_status == 1003){
            context.output(cancelrate,(i.id,1,1))
          }else{
            context.output(cancelrate,(i.id,1,0))
          }
        }
      })

    val totalcount = dataStream
      .filter(data => data.order_status != 1003&&data.order_status!= 1006)
      .map(data =>(data.id,1))
      .keyBy(_=>true)
      .sum(1)
      .map(_._2.toString)

    val redissink = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()
    totalcount.addSink(new RedisSink[String](redissink,new redis1("totalcount")))

    totalcount.print("a")
    val refund = dataStream
      .getSideOutput(refundcount)
      .keyBy(_=>true)
      .window(TumblingEventTimeWindows.of(Time.minutes(1)))
      .sum(1)
      .map(_._2.toString)

   refund.addSink(new RedisSink[String](redissink,new redis1("refundcountminute")))
    //refund.print("b")


    val cancel = dataStream
      .getSideOutput(cancelrate)
      .keyBy(_=>true)
      .window(TumblingEventTimeWindows.of(Time.minutes(1)))
      .aggregate(new agg)
      .map(data =>{
        f"${data}%.1f"+"%"
      })
      .map(_.toString)


    cancel.addSink(new RedisSink[String](redissink,new redis1("cancelrate")))
      //cancel.print("c")


    env.execute()
  }
  class agg extends AggregateFunction[(Long,Int,Int),(Int,Int),Double] {
    override def createAccumulator(): (Int, Int) = (0,0)

    override def add(in: (Long, Int, Int), acc: (Int, Int)): (Int, Int) = (acc._1+in._2,acc._2+in._3)

    override def getResult(acc: (Int, Int)): Double = (acc._2 / acc._1.toDouble)

    override def merge(acc: (Int, Int), acc1: (Int, Int)): (Int, Int) = ???
  }

  class redis1(key:String) extends RedisMapper[String] {
    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: String): String =key

    override def getValueFromData(t: String): String =
     { println(s"Sending to Redis: $t")
      t}
  }
}
