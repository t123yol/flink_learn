package NationalContestQuestions

import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.state.{ListState, ListStateDescriptor, ValueStateDescriptor}
import org.apache.flink.streaming.api.functions.co
import org.apache.flink.streaming.api.functions.co.{CoFlatMapFunction, CoProcessFunction, KeyedCoProcessFunction}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.util.Collector
import scala.collection.convert.ImplicitConversions._
import practise.{NC11D, NC11I, NC11JoinStream}

import java.text.SimpleDateFormat
import java.time.Duration
//使用connect的方式，对订单信息跟订单详细信息的数据进行联结 得到一种新的数据结构的流的结果
object NC111Connect {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val data = env.readTextFile("input/561.txt")

    val data1 = data
      .filter(_.startsWith("订单信息"))
      .map(data =>{
           val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","")
          if(arr(i) == ""){
            arr(i) = "null"
          }}
        NC11I(arr(6).toLong,arr(1).toLong,arr(2),arr(5).toInt,arr(4).toDouble,new SimpleDateFormat("yyyy/MM/dd HH:mm:ss").parse(arr(11)).getTime,new SimpleDateFormat("yyyy/MM/dd HH:mm:ss").parse(arr(12)).getTime,arr(20).toDouble)
      }).assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC11I](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC11I] {
        override def extractTimestamp(t: NC11I, l: Long): Long = Math.max(t.operate_time,t.create_time)
      }))

    val data2 = data
      .filter(_.startsWith("订单详细信息"))
      .map(data=>{
        val arr = data.split(",")
        for(i<- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","")
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        NC11D(arr(2).toLong,arr(4),arr(7),new SimpleDateFormat("yyyy/MM/dd HH:mm:ss").parse(arr(8)).getTime)
      }).assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC11D](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC11D] {
        override def extractTimestamp(t: NC11D, l: Long): Long = t.create_time
      }))

    data1
      .keyBy(_.Id)
      .connect(data2.keyBy(_.orderId))
      .process(new listState)
      .print()

    env.execute()

  }
 class listState extends CoProcessFunction[NC11I,NC11D,NC11JoinStream] {
   lazy val data1 = getRuntimeContext.getListState(new ListStateDescriptor[NC11I]("NC11I",classOf[NC11I]))
   lazy val data2 = getRuntimeContext.getListState(new ListStateDescriptor[NC11D]("NC11D",classOf[NC11D]))
   override def processElement1(in1: NC11I, context: CoProcessFunction[NC11I, NC11D, NC11JoinStream]#Context, collector: Collector[NC11JoinStream]): Unit = {
     data1.add(in1)
     for (in2 <- data2.get()){
       if(in2.orderId == in1.Id){
         collector.collect(NC11JoinStream(in1.userId,in1.consignee,in2.orderId,in1.orderStatus,in2.sku_name,in2.sku_num,in1.finalTotalAmount,in1.feihtfee,in1.create_time,in1.operate_time))
       }
     }
   }

   override def processElement2(in2: NC11D, context: CoProcessFunction[NC11I, NC11D, NC11JoinStream]#Context, collector: Collector[NC11JoinStream]): Unit = {
     data2.add(in2)
     for (in1 <- data1.get()){
       if (in1.Id == in2.orderId){
         collector.collect(NC11JoinStream(in1.userId,in1.consignee,in2.orderId,in1.orderStatus,in2.sku_name,in2.sku_num,in1.finalTotalAmount,in1.feihtfee,in1.create_time,in1.operate_time))
       }
     }
   }
 }
}

