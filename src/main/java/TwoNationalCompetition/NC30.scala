package TwoNationalCompetition

import NationalContestQuestions.NC04.StringToTime
import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.ListStateDescriptor
import org.apache.flink.configuration.Configuration
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.apache.flink.streaming.api.functions.sink.{RichSinkFunction, SinkFunction}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.util.Collector
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Put, Table}
import org.apache.hadoop.hbase.util.Bytes

import java.time.Duration
import scala.collection.convert.ImplicitConversions.`iterable AsScalaIterable`

case class NC30(id:Long,consignee:String,consignee_tel:String,final_total_amount:Double,order_status:Int,user_id:Long,delivery_address:String,order_comment:String,out_trade_no:String,trade_body:String,create_time:Long,operate_time:Long,expire_time:Long,tracking_no:String,parent_order_id:String,img_url:String,province_id:String,benefit_reduce_amount:String,original_total_amount:String,feight_fee:String)
object NC30 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("console-consumer-1519")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")

    val hbase = OutputTag[NC30]("hbase")
    val cancel = OutputTag[(Long,Int,Int)]("cancel")
    val dataStream = data
      .filter(data => !data.contains("id") && data.startsWith("I") && data.length >4)
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        NC30(arr(1).toLong,arr(2),arr(3),arr(4).toDouble,arr(5).toInt,arr(6).toLong,arr(7),arr(8),arr(9),arr(10),StringToTime(arr(11)),StringToTime(arr(12)),StringToTime(arr(13)),arr(14),arr(15),arr(16),arr(17),arr(18),arr(19),arr(20))
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC30](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC30] {
        override def extractTimestamp(t: NC30, l: Long): Long = if(t.operate_time > t.create_time)t.operate_time else  t.create_time
      }))
      .process(new ProcessFunction[NC30,NC30] {
        override def processElement(i: NC30, context: ProcessFunction[NC30, NC30]#Context, collector: Collector[NC30]): Unit = {
          if(i.order_status == 1003) {
            context.output(cancel, (i.id,1,0))
          }else{
            context.output(cancel,(i.id,1,1))
          }

          if(i.order_status == 1003){
            context.output(hbase,i)
          }else{
            collector.collect(i)
          }
        }
      })


    val rate = dataStream
      .getSideOutput(cancel)
      .keyBy(_._1)
      .window(TumblingEventTimeWindows.of(Time.minutes(1)))
      .aggregate(new AggregateFunction[(Long,Int,Int),(Int,Int),Double] {
        override def createAccumulator(): (Int, Int) = (0,0)

        override def add(in: (Long, Int, Int), acc: (Int, Int)): (Int, Int) = (acc._1+in._2,acc._2+in._3)

        override def getResult(acc: (Int, Int)): Double = (acc._2 / acc._1.toDouble)

        override def merge(acc: (Int, Int), acc1: (Int, Int)): (Int, Int) = ???
      })

    val hbas = dataStream
      .getSideOutput(hbase)

      hbas.addSink(new RichSinkFunction[NC30] {
        var conn:Connection = _
        var table:Table =_
        override def open(parameters: Configuration): Unit ={
          val configuration = HBaseConfiguration.create()
          configuration.set("hbase.zookeeper.quorum","chenzepeng5,chenzepeng6,chenzepeng7")
          conn = ConnectionFactory.createConnection(configuration)
          table = conn.getTable(TableName.valueOf("shtd_result:order_info"))
        }

        override def invoke(value: NC30, context: SinkFunction.Context): Unit = {
          val put = new Put(Bytes.toBytes(value.id))
          put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("rowkey"),Bytes.toBytes(value.id))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("id"), Bytes.toBytes(value.id))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("consignee"), Bytes.toBytes(value.consignee))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("consignee_tel"), Bytes.toBytes(value.consignee_tel))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("final_total_amount"), Bytes.toBytes(value.final_total_amount))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("order_status"), Bytes.toBytes(value.order_status))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("user_id"), Bytes.toBytes(value.user_id))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("delivery_address"), Bytes.toBytes(value.delivery_address))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("order_comment"), Bytes.toBytes(value.order_comment))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("out_trade_no"), Bytes.toBytes(value.out_trade_no))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("trade_body"), Bytes.toBytes(value.trade_body))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("create_time"), Bytes.toBytes(value.create_time))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("operate_time"), Bytes.toBytes(value.operate_time))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("expire_time"), Bytes.toBytes(value.expire_time))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("tracking_no"), Bytes.toBytes(value.tracking_no))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("parent_order_id"), Bytes.toBytes(value.parent_order_id))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("img_url"), Bytes.toBytes(value.img_url))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("province_id"), Bytes.toBytes(value.province_id))
          put.addColumn(Bytes.toBytes("cf1"), Bytes.toBytes("benefit_reduce_amount"), Bytes.toBytes(value.benefit_reduce_amount))
          table.put(put)
        }
      })
    hbas.print()
    env.execute()
  }
}
