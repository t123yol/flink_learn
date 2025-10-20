package practise

import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.functions.JoinFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time

import java.text.SimpleDateFormat
import java.time.Duration
//使用windowJoin的方式，对订单信息跟订单详细信息的数据进行联结 得到一种新的数据结构的流的结果
case class NC11I(userId:Long,Id:Long,consignee:String,orderStatus:Int,finalTotalAmount:Double,create_time:Long,operate_time:Long,feihtfee:Double)
case class NC11D(orderId:Long,sku_name:String,sku_num:String,create_time:Long)
case class NC11JoinStream(userId:Long,consignee:String,orderId:Long,orderStatus:Int,skuName:String,skuNum:String,finalTotalAmount:Double,feightFee:Double,createtime:Long,operatetime:Long)
object NC111 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val data = env.readTextFile("input/561.txt")

    val data1 = data
      .filter(_.startsWith("订单信息"))
      .map(data=>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == null){
            arr(i) = "null"
          }
        }
        NC11I(arr(6).toLong,arr(1).toLong,arr(2),arr(5).toInt,arr(4).toDouble,new SimpleDateFormat("yyyy/MM/dd HH:mm:ss").parse(arr(11)).getTime,new SimpleDateFormat("yyyy/MM/dd HH:mm:ss").parse(arr(12)).getTime,arr(20).toDouble)
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC11I](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC11I] {
        override def extractTimestamp(t: NC11I, l: Long): Long = if(t.create_time > t.operate_time)t.create_time else t.operate_time
      }))
//data1.map(data=>data.Id).print("data1")
    val data2 = data
      .filter(_.startsWith("订单详细信息"))
      .map(data =>{
        val arr = data.split(",")
        for(i<- 0 to arr.length -1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == "") {
            arr(i) = "null"
          }
        }
        NC11D(arr(2).toLong,arr(4),arr(7),new SimpleDateFormat("yyyy/MM/dd HH:mm:ss").parse(arr(8)).getTime)
      }).assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC11D](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC11D] {
        override def extractTimestamp(t: NC11D, l: Long): Long = t.create_time
      }))
//data2.map(data=>data.orderId).print("data2")
    data1.join(data2)
      .where(_.Id)
      .equalTo(_.orderId)
      .window(TumblingEventTimeWindows.of(Time.days(2)))
      .apply(new JoinFunction[NC11I,NC11D,NC11JoinStream] {
        override def join(in1: NC11I, in2: NC11D): NC11JoinStream = {
          NC11JoinStream(in1.userId,in1.consignee,in2.orderId,in1.orderStatus,in2.sku_name,in2.sku_num,in1.finalTotalAmount,in1.feihtfee,in1.operate_time,in1.operate_time)
        }
      }).print()



    env.execute()

  }
}
