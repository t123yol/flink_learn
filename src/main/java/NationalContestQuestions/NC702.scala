package NationalContestQuestions

import NationalContestQuestions.NC02.{MyredisMapper, MyredisMapper1}
import NationalContestQuestions.NC04.StringToTime
import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.functions.{JoinFunction, RichFlatMapFunction}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.ListStateDescriptor
import org.apache.flink.configuration.Configuration
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.sink.{RichSinkFunction, SinkFunction}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.util.Collector
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Put, Table}
import org.apache.hadoop.hbase.util.Bytes

import java.time.Duration
import scala.collection.convert.ImplicitConversions.`iterable AsScalaIterable`
case class NC702(id:Long,final_total_amount:Double,order_status:Int,create_time:Long,operate_time:Long)
object NC702 {
  def main(args: Array[String]): Unit = {
    val env =StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("console-consumer-74310")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")


    val detail = data
      .filter(data=>data.length>4&&data.startsWith("D")&& !data.contains("id"))
      .map(data =>{
        val arr = data.split(",")
        for( i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        NC602(arr(1).toLong,arr(2).toLong,arr(3).toLong,arr(6).toLong,arr(7).toInt,StringToTime(arr(8)))
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC602](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC602] {
        override def extractTimestamp(t: NC602, l: Long): Long = t.create_time
      }))

    val order = data
      .filter(data=>data.startsWith("I")&&data.length > 4&& !data.contains("id"))
      .map(data =>{
        val arr = data.split(",")
        for(i<-0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        NC702(arr(1).toLong,arr(4).toLong,arr(5).toInt,StringToTime(arr(11)),StringToTime(arr(12)))
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC702](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC702] {
        override def extractTimestamp(t: NC702, l: Long): Long = if(t.operate_time > t.create_time) t.operate_time else t.create_time
      }))

    order.print()
    val order_total = order
      .filter(data => data.order_status != 1003 && data.order_status != 1005 && data.order_status != 1006)
      .map(data =>(data.id,data.final_total_amount))
      .keyBy(_._1)
      .sum(1)


    val detail_sku = detail
      .map(data=>(data.order_id,data.sku_num))
      .keyBy(_._1)
      .sum(1)

   // detail_sku.print()
   val HBase= order_total.join(detail_sku)
      .where(_._1)
      .equalTo(_._1)
      .window(TumblingEventTimeWindows.of(Time.days(2)))
      .apply(new JoinFunction[(Long,Double),(Long,Int),(Long,Double,Int)] {
        override def join(in1: (Long, Double), in2: (Long, Int)): (Long, Double, Int) = {
          (in1._1,in1._2,in2._2)
        }
      })


    val TopN = detail
      .map(data => (data.sku_id,data.order_price * data.sku_num))
      .keyBy(_._1)
      .sum(1)
      .keyBy(_=>true)
      .flatMap(new TopN(3))
     // .print()

   // val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").build()
   // TopN.addSink(new RedisSink[String](redis,new MyredisMapper1("top3itemconsumption")))
 //  order_total.map(_._2.toInt).addSink(new RedisSink[Int](redis,new MyredisMapper("totalcount")))


    HBase.print()
    HBase.addSink(new RichSinkFunction[(Long, Double, Int)] {
      var conn:Connection = _
      var table:Table = _
      override def open(parameters: Configuration): Unit ={
        val configuration = HBaseConfiguration.create()
        configuration.set("hbase.zookeeper.quorum", "chenzepeng5,chenzepeng6,chenzepeng7")
        conn = ConnectionFactory.createConnection(configuration)
        table = conn.getTable(TableName.valueOf("shtd_result:orderpositiveaggr"))
      }

      override def invoke(value: (Long, Double, Int), context: SinkFunction.Context): Unit = {

        val put = new Put(Bytes.toBytes(value._1))
        put.addColumn(Bytes.toBytes("info"),Bytes.toBytes("rowkey"),Bytes.toBytes(value._1))
        put.addColumn(Bytes.toBytes("info"),Bytes.toBytes("id"),Bytes.toBytes(value._1))
        put.addColumn(Bytes.toBytes("info"),Bytes.toBytes("orderprice"),Bytes.toBytes(value._2))
        put.addColumn(Bytes.toBytes("info"),Bytes.toBytes("orderdetailcount"),Bytes.toBytes(value._3))

        table.put(put)
        println(s"${value._1}")
      }

      override def close(): Unit = {
        println("ok")
        if(conn != null){
          conn.close()
        }
        if(table!=null){
          table.close()
        }
      }
    })
    env.execute()

  }
  class TopN(i:Int) extends RichFlatMapFunction[(Long,Long),String] {
    lazy val list = getRuntimeContext.getListState(new ListStateDescriptor[(Long,Long)]("list",classOf[(Long,Long)]))
    override def flatMap(in: (Long, Long), collector: Collector[String]): Unit = {
      list.add(in)
      val topN = list.get().toList.sortBy(-_._2)
        .take(i)
        .map(data => {
          val fl = f"${data._2}%.1f"
          s"${data._1}:$fl"
        })
        .mkString(",")

      collector.collect(s"[$topN]")
    }
  }
}
