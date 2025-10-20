package NationalContestQuestions

import NationalContestQuestions.NC04.StringToTime
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.ProcessWindowFunction
import org.apache.flink.streaming.api.windowing.assigners.{SlidingEventTimeWindows, TumblingEventTimeWindows}
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector

import java.sql.Date
import java.text.SimpleDateFormat
case class NC902(ID:Int,state:String,start_time:Long,handleSate:Int)
object NC902 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("changerecord")
      .setGroupId("console-consumer-72138")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")
    //val data = env.readTextFile("input/changerecord.txt")

    val dataStream = data.filter(data => data.length >4)
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        NC902(arr(1).toInt,arr(3),StringToTime(arr(4)),arr(6).toInt)
      })
      .assignAscendingTimestamps(_.start_time)
      .filter(data => data.state =="预警"&& data.handleSate == 0)
      .map(data => (data.ID,1))
      .keyBy(_._1)
      .window(TumblingEventTimeWindows.of(Time.minutes(3)))
      .aggregate(new agg,new win)
      .print()

    env.execute()
  }
  class  agg extends AggregateFunction[(Int,Int),(Int,Int),(Int,Int)] {
    override def createAccumulator(): (Int, Int) = (0,0)

    override def add(in: (Int, Int), acc: (Int, Int)): (Int, Int) = (in._1,in._2+acc._2)

    override def getResult(acc: (Int, Int)): (Int, Int) = (acc._1,acc._2)

    override def merge(acc: (Int, Int), acc1: (Int, Int)): (Int, Int) = ???
  }
  class win extends ProcessWindowFunction[(Int,Int),String,Int,TimeWindow] {
    override def process(key: Int, context: Context, elements: Iterable[(Int, Int)], out: Collector[String]): Unit = {
      val sum = elements.iterator.next()
      val win = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(context.window.getEnd))
      out.collect(s"${sum._1},${sum._2},${win}")
    }
  }

}
