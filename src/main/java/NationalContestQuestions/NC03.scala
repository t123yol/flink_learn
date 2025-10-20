package NationalContestQuestions

import KeyedState.ValueState.Valuestate
import com.google.gson.Gson
import com.nimbusds.jose.util.StandardCharset
import org.apache.hadoop.hbase.client.Put
import org.apache.hadoop.hbase.util.Bytes
import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.functions.{AggregateFunction, RichFlatMapFunction}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.{ListState, ListStateDescriptor, MapStateDescriptor, ValueStateDescriptor}
import org.apache.flink.api.common.typeinfo.{BasicTypeInfo, TypeInformation}
import org.apache.flink.api.java.typeutils.RowTypeInfo
import org.apache.flink.api.scala.DataSet
import org.apache.flink.api.scala.typeutils.Types
import org.apache.flink.configuration.Configuration
import org.apache.flink.connector.jdbc.JdbcInputFormat.JdbcInputFormatBuilder
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.{ProcessFunction, co}
import org.apache.flink.streaming.api.functions.co.{CoMapFunction, CoProcessFunction}
import org.apache.flink.streaming.api.functions.sink.{RichSinkFunction, SinkFunction}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}
import org.apache.flink.util.Collector
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName, util}
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Put, Table}

import java.text.SimpleDateFormat
import java.time.Duration
import scala.collection.convert.ImplicitConversions.`iterable AsScalaIterable`
import scala.collection.mutable.ListBuffer
case class NC03(rowkey:Long,id:Long,consignee:String,consignee_tel:String,final_total_amount:Double,order_status:Int,user_id:Long,delivery_address:String,order_comment:String,out_trade_no:String,trade_body:String,create_time:Long,operate_time:Long,expire_time:Long,tracking_no:String,parent_order_id:String,img_url:String,province_id:Int,benefit_reduce_amount:Double)
case class userconsumption(id:Long,name:String,amount:Double)
object NC03 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val source = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("console-consumer-68976")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val cancelrate = OutputTag[(Long,Int,Int)]("cancel")

    val hbase = OutputTag[NC03]("hbase")


    val sink = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()
    val data = env.fromSource(source,WatermarkStrategy.noWatermarks(),"KafkaSource")
//val data = env.readTextFile("input/9898.txt")
    val dataStream = data
      .filter(data => data.startsWith("I")&&data.length > 4 && !data.contains("id"))
      .map(data =>{
        val arr = data.split(",")
       for (i <- 0 to arr.length-1){
         arr(i) = arr(i).replace("\"","").trim
         if(arr(i) == "") {
           arr(i) = null
         }
       }
        NC03(arr(1).toLong,arr(1).toLong,arr(2),arr(3),arr(4).toDouble,arr(5).toInt,arr(6).toLong,arr(7),arr(8),arr(9),arr(10),
          new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(11)).getTime,
          new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(12)).getTime,
          new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(13)).getTime,
          arr(14),arr(15),arr(16),arr(17).toInt,arr(18).toDouble
        )
      })

      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC03](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC03] {
        override def extractTimestamp(t: NC03, l: Long): Long = if(t.operate_time > t.create_time) t.operate_time else t.create_time
      }))
      .process(new ProcessFunction[NC03,NC03] {
        override def processElement(i: NC03, context: ProcessFunction[NC03, NC03]#Context, collector: Collector[NC03]): Unit = {
          if(i.order_status == 1003){
              context.output(hbase,i)
          }else collector.collect(i)

          if(i.order_status ==1003){
            context.output(cancelrate,(i.id,0,1))
          }else context.output(cancelrate,(i.id,1,1))
        }
      })

   val a =  dataStream.filter(data => data.order_status != 1005 && data.order_status != 1006 )
      .map(data =>userconsumption(data.id,data.consignee,data.final_total_amount))
      .keyBy(_.id)
      .reduce((a,b)=>userconsumption(a.id,a.name,a.amount + b.amount))
      .keyBy(_ => true)//使用全局分组，将所有数据全都分到同一个分区里，从而进行全局的数据处理，如果是key(_.id)会导致逻辑分组，将数据分到不同的风区，这样所得到的TOPN是各区（局部）的TOPN，而不是全部数据的TOPN
      //因此使用全局分组适用于所有用户的数据进行全局排序的情况
      .flatMap(new MaxValue(2))
      .map(_.toString)

      a.addSink(new RedisSink[String](sink,new redissink("top2userconsumption")))

   a.print()

    dataStream.getSideOutput(cancelrate)
      .keyBy(_._1)
      .window(TumblingEventTimeWindows.of(Time.minutes(1)))
      .aggregate(new agg)
      .map(data =>{
        f"${data * 100}%.1f%%"})
      .addSink(new RedisSink[String](sink,new redissink1("cancelrate")))
    //.print()

//    dataStream.getSideOutput(hbase)
//      .addSink(new hbasesink)

    env.execute()
  }
  class MaxValue(i :Int) extends RichFlatMapFunction[userconsumption,String] {
    lazy val listValue = getRuntimeContext.getListState[userconsumption](new ListStateDescriptor[userconsumption]("max_amount",classOf[userconsumption]))
    override def flatMap(in: userconsumption, collector: Collector[String]): Unit = {
      listValue.add(in)
      val maxValue = listValue.get()
        .toList
        .sortBy(-_.amount)
        .take(i)
        .map(data => s"${data.id}:${data.name}:${data.amount}")
        .mkString(",")
      collector.collect(s"[${maxValue}]")
    }

      }

  }
  class agg extends AggregateFunction[(Long,Int,Int),(Int,Int),Double] {
    override def createAccumulator(): (Int, Int) = (0,0)

    override def add(in: (Long, Int, Int), acc: (Int, Int)): (Int, Int) = (in._2 +acc._1,in._3+acc._2)

    override def getResult(acc: (Int, Int)): Double =   acc._1.toDouble / acc._2

    override def merge(acc: (Int, Int), acc1: (Int, Int)): (Int, Int) = ???
  }

  class hbasesink extends RichSinkFunction[NC03]{
      var connection :Connection = _
    var table :Table =_

    override def open(parameters: Configuration): Unit = {
       val config = HBaseConfiguration.create()
      config.set("hbase.zookeeper.quorm","chenzepeng5")
      config.set("hbase.zookeeper.property.clientPort","2181")
      connection = ConnectionFactory.createConnection(config)
       table = connection.getTable(TableName.valueOf("shtd_result:order_info"))

    }

    override def invoke(value: NC03, context: SinkFunction.Context): Unit = {
     val put = new  Put(Bytes.toBytes(value.rowkey))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("id"), Bytes.toBytes(value.id))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("consignee"), Bytes.toBytes(value.consignee))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("consignee_tel"), Bytes.toBytes(value.consignee_tel))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("final_total_amount"), Bytes.toBytes(value.final_total_amount))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("order_status"), Bytes.toBytes(value.order_status))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("user_id"), Bytes.toBytes(value.user_id))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("delivery_address"), Bytes.toBytes(value.delivery_address))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("order_comment"), Bytes.toBytes(value.order_comment))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("out_trade_no"), Bytes.toBytes(value.out_trade_no))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("trade_body"), Bytes.toBytes(value.trade_body))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("create_time"), Bytes.toBytes(value.create_time))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("operate_time"), Bytes.toBytes(value.operate_time))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("expire_time"), Bytes.toBytes(value.expire_time))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("tracking_no"), Bytes.toBytes(value.tracking_no))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("parent_order_id"), Bytes.toBytes(value.parent_order_id))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("img_url"), Bytes.toBytes(value.img_url))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("province_id"), Bytes.toBytes(value.province_id))
      put.addColumn(Bytes.toBytes("info"), Bytes.toBytes("benefit_reduce_amount"), Bytes.toBytes(value.benefit_reduce_amount))
      table.put(put)
    }


}
class redissink(key:String) extends RedisMapper[String]{

  override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

  override def getKeyFromData(t: String): String = key

  override def getValueFromData(t: String): String = t.toString
}

class redissink1(key:String) extends RedisMapper[String]{

  override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

  override def getKeyFromData(t: String): String =  key

  override def getValueFromData(t: String): String = t.toString
}