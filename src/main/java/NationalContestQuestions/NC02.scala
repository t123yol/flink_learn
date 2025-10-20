package NationalContestQuestions

import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.WindowFunction
import org.apache.flink.streaming.api.windowing.assigners.{SlidingEventTimeWindows, SlidingProcessingTimeWindows, TumblingEventTimeWindows, TumblingProcessingTimeWindows}
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}
import org.apache.flink.util.Collector

import java.text.SimpleDateFormat
import java.time.Duration
case class NC02(id:Long,order_status:Int,create_time:Long,operate_time:Long)
object NC02 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("console-consumer-39207")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val refund = OutputTag[(Long,Int)]("refundcount")
    val cancel = OutputTag[(Long,Int,Int)]("cancelrate")

    //etl处理操作
 //   val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")
  val data = env.readTextFile("input/order_data.txt")
    val dataStream = data
      .filter(data => data.startsWith("I") && data.length > 4 && !data.contains("id"))
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length -1){
          arr(i) = arr(i).replace("\"","")
          if(arr(i) == ""){
            arr(i)  = null
          }
        }
        NC02(arr(1).trim.toLong,arr(5).trim.toInt,
          new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(11)).getTime,
          new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(12)).getTime
        )
      })
      //定义无序数据处理的水位线
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC02](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC02] {
        override def extractTimestamp(t: NC02, l: Long): Long = Math.max(t.operate_time,t.create_time)
      }))

      //对满足不同条件的数据进行分流，只需统计订单数量
      .process(new ProcessFunction[NC02,NC02] {
        override def processElement(i: NC02, context: ProcessFunction[NC02, NC02]#Context, collector: Collector[NC02]): Unit = {
          //满足orde_status == 1005的数据，标识为（i.id,1）,其中i.id是数据标志，用作key，方便后续开窗口，第二个参数，用于标识有1条数据，用于后续的求和
          if (i.order_status == 1005){
            context.output(refund,(i.id,1))
          }
          else collector.collect(i)     //主流数据

          //题目要求取消订单占所有订单的占比，第二个参数为是否满足是取消订单的，是就为1，不是为0，将它们相加起来就是取消订单的数量，第3个参数，相加起来就是全部的订单数量
          if (i.order_status == 1003){
            context.output(cancel,(i.id,1,1))
          }else context.output(cancel,(i.id,0,1))
        }
      })

    val sink = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()

    //主流数据处理
   val master = dataStream.filter(data => data.order_status != 1006 && data.order_status != 1003)
      .map(data => 1)    //因为只需要统计订单数量，所以不需要改数据具体的信息
      .keyBy(_=>true)
       .sum(0)
      //.print("主流输出")
//       .addSink(new RedisSink[Int](sink,new MyredisMapper("totalcount")))


//分流操作的数据有（id,1）,前者作为key，方便开窗，后者才是用来统计订单数
    dataStream.getSideOutput(refund)
      .keyBy(_._1)
      .window(TumblingEventTimeWindows.of(Time.minutes(1)))   //题目要求统计每分钟内的订单数，因此设置1分钟的窗口时间
      .reduce((a,b) => (a._1+b._1,a._2+b._2))
      .map(data=> data._2)
  //    .print()
 // .addSink(new RedisSink[Int](sink,new MyredisMapper("refundcountminute")))


    dataStream.getSideOutput(cancel)
      .keyBy(_._1)
      .window(TumblingEventTimeWindows.of(Time.minutes(1)))
      .aggregate(new aggerateion)
      .map(data => {
        f"${data * 100}%.1f%%"
      })
      //.addSink(new RedisSink[String](sink,new MyredisMapper1("cancelrate")))
      .print()
    env.execute()
  }
  //用于求出取消订单数量占全部订单的比例
  class aggerateion extends AggregateFunction[(Long,Int,Int),(Int,Int),Double]{
    override def createAccumulator(): (Int, Int) = (0,0)     //初始化acc

    override def add(in: (Long, Int, Int), acc: (Int, Int)): (Int, Int) = (acc._1+in._2,acc._2+in._3)   //前者是取消订单数，后者是全部订单数

    override def getResult(acc: (Int, Int)): Double = (acc._1.toDouble / acc._2)

    override def merge(acc: (Int, Int), acc1: (Int, Int)): (Int, Int) = ???
  }
  class MyredisMapper(key:String) extends RedisMapper[Int]{
    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: Int): String = key

    override def getValueFromData(t: Int): String = t.toString
  }
  class MyredisMapper1(key:String) extends RedisMapper[String]{
    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: String): String = key

    override def getValueFromData(t: String): String = t
  }

}
