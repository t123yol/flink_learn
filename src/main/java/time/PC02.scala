package time

import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.ListStateDescriptor
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.{KeyedProcessFunction, ProcessFunction}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}
import org.apache.flink.util.Collector

import java.text.SimpleDateFormat


import java.time.Duration
import scala.collection.convert.ImplicitConversions.`iterable AsScalaIterable`
case class PC02(id:Long,consignee:String,final_total_amount:Double,order_status:Int,user_id:Long,create_time:Long,operate_time:Long)
object PC02 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("console-consumer-92820")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")

    val cancel = OutputTag[(Long,Int,Int)]("cancel")
    val dataStream = data
      .filter(data => data.length > 4 && !data.contains("id") && data.startsWith("I"))
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        PC02(arr(1).toLong,arr(2),arr(4).toDouble,arr(5).toInt,arr(6).toLong,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(11)).getTime,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(12)).getTime)
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[PC02](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[PC02] {
        override def extractTimestamp(t: PC02, l: Long): Long = if(t.operate_time > t.create_time) t.operate_time else t.create_time
      }))
      .process(new ProcessFunction[PC02,(Long,String,Double)] {
        override def processElement(i: PC02, context: ProcessFunction[PC02, (Long, String, Double)]#Context, collector: Collector[(Long, String, Double)]): Unit = {
          if(i.order_status != 1003 && i.order_status != 1005 && i.order_status != 1006){
            collector.collect((i.user_id,i.consignee,i.final_total_amount))
          }

          if(i.order_status == 1003){
            context.output(cancel,(i.id,1,1))
          }else{
            context.output(cancel,(i.id,1,0))
          }
        }
      })

    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()

    val topN = dataStream
      .keyBy(_._1)
      .sum(2)
      .keyBy(_=> true)
      .process(new KeyedProcessFunction[Boolean,(Long,String,Double),String] {
        lazy val listState = getRuntimeContext.getListState(new ListStateDescriptor[(Long,String,Double)]("listState",classOf[(Long,String,Double)]))
        override def processElement(i: (Long, String, Double), context: KeyedProcessFunction[Boolean, (Long, String, Double), String]#Context, collector: Collector[String]): Unit = {
          listState.add(i)
          val topN = listState.get().toList.sortBy(-_._3).take(2).map(data => s"${data._1}:${data._2}:${data._3}").mkString(",")
          collector.collect(s"[${topN}]")
        }
      })
    topN.print()
      topN.addSink(new RedisSink[String](redis,new redis1("top2userconsumption")))

    val cancelrate = dataStream
      .getSideOutput(cancel)
      .keyBy(_._1)
      .window(TumblingEventTimeWindows.of(Time.minutes(1)))
      .aggregate(new AggregateFunction[(Long,Int,Int),(Int,Int),Double] {
        override def createAccumulator(): (Int, Int) = (0,0)

        override def add(in: (Long, Int, Int), acc: (Int, Int)): (Int, Int) = (acc._1+in._2,acc._2+in._3)

        override def getResult(acc: (Int, Int)): Double = acc._2 / acc._1.toDouble

        override def merge(acc: (Int, Int), acc1: (Int, Int)): (Int, Int) = ???
      })
      .map(data =>{
        f"${data*100}%.1f%%"
      })

    cancelrate.print()
    cancelrate.addSink(new RedisSink[String](redis,new redis1("cancelrate")))

    env.execute()
  }
  class redis1(key:String) extends RedisMapper[String] {
    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: String): String = key

    override def getValueFromData(t: String): String = t
  }
}
