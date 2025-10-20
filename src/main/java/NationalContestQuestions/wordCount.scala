package NationalContestQuestions

import org.apache.commons.net.ntp.TimeStamp
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.createTypeInformation
import org.apache.flink.streaming.api.scala.function.WindowFunction
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}
import org.apache.flink.util.Collector

import java.text.SimpleDateFormat
import java.time.DateTimeException
import java.time.format.DateTimeFormatter
case class Produce(machine_id:Long,start_time:Long,state:Int)
case class Chnage(machine_id:Long,state:String,start_time:Long)
object wordCount {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("ChangeRecord")
      .setGroupId("console-consumer-56817")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")

    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()
    val dataStream = data
      .filter(data => {data.length > 6 && data.startsWith("P")})
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","")
          if(arr(i) == ""){
            arr(i) = "0"
          }
        }
        Produce(arr(2).toLong,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(5)).getTime,arr(10).toInt)
      })
      .assignAscendingTimestamps(_.start_time)
      .filter(data => data.state == 1)
      .map(data => (data.machine_id,1))
      .keyBy(_._1)
      .window(TumblingProcessingTimeWindows.of(Time.minutes(5)))
      .aggregate(new agg,new win)
      .addSink(new RedisSink[String](redis,new redis1("totalproduce")))

    val dataStream1 = data
      .filter(data => {
        data.length > 6 && data.startsWith("P")
      })
      .map(data => {
        val arr = data.split(",")
        for (i <- 0 to arr.length - 1) {
          arr(i) = arr(i).replace("\"", "")
          if (arr(i) == "") {
            arr(i) = "0"
          }
        }
        Chnage(arr(2).toLong, arr(4), new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(5)).getTime)
      })
      .assignAscendingTimestamps(_.start_time)
      .filter(data => data.state == "预警")
      .map(data => (data.machine_id,data.start_time))
      .keyBy(_._1)
      .process(new KeyedProcessFunction[Long,(Long,Long),String] {
        lazy val state = getRuntimeContext.getState(new ValueStateDescriptor[Long]("state",classOf[Long]))
        override def processElement(i: (Long, Long), context: KeyedProcessFunction[Long, (Long, Long), String]#Context, collector: Collector[String]): Unit = {
          val lastTime = Option(state.value()).getOrElse(0L)
          if(i._2 - lastTime > 30000L ){
            val machine_id = i._1
            val time = new TimeStamp(i._2)
            collector.collect(s"${machine_id},${time}:设备${machine_id}连续 30 秒为预警状态请尽快处理！")
            state.update(i._2)
          }
        }
      })
      .addSink(new RedisSink[String](redis,new redis1("warning30sMachine")))

    env.execute()
  }
  class agg extends AggregateFunction[(Long,Int),(Long,Int),(Long,Int)] {
    override def createAccumulator(): (Long, Int) = (0L,0)

    override def add(in: (Long, Int), acc: (Long, Int)): (Long, Int) = (in._1,acc._2+in._2)

    override def getResult(acc: (Long, Int)): (Long, Int) = (acc._1,acc._2)

    override def merge(acc: (Long, Int), acc1: (Long, Int)): (Long, Int) = ???
  }

  class win extends WindowFunction[(Long,Int),String,Long,TimeWindow] {
    override def apply(key: Long, window: TimeWindow, input: Iterable[(Long, Int)], out: Collector[String]): Unit = {
      val (machine_id,count) = input.last
      val oo = s"${machine_id},${count}"
      out.collect(oo)
    }
  }

  class redis1(key:String) extends RedisMapper[String] {
    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: String): String = key

    override def getValueFromData(t: String): String = t
  }
}
