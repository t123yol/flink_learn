package practise

import NationalContestQuestions.NC02
import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time

import java.text.SimpleDateFormat
import java.time.Duration
case class NC101(id:String,order_stataus:Int,amount:Double,create_time:Long,province_id:Int)
object NC101 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val data = env.readTextFile("input/0000.txt")

    val dataStream = data
      .filter(data => data.startsWith("订单信息") && data.length >4)
      .map(
      data =>{
        val arr = data.split(",")
        for(i <- 0 until  arr.length){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        NC101(arr(1),arr(5).toInt,arr(4).toDouble,new SimpleDateFormat("yyyy/MM/dd HH:mm:ss").parse(arr(11)).getTime, arr.length - 4)
      }
    )
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC101](Duration.ofSeconds(5))
        .withTimestampAssigner(new SerializableTimestampAssigner[NC101] {
          override def extractTimestamp(t: NC101, l: Long): Long = t.create_time
        }))
      .keyBy(data => (data.province_id , data.order_stataus))
//      .window(TumblingEventTimeWindows.of(Time.days(1)))
//      .reduce()
//      .map(data => {(data.province_id,data.order_stataus,data.amount)})
//      .print()

env.execute()
  }
}
