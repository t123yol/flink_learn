package time

import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.functions.AggregateFunction
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.ListStateDescriptor
import org.apache.flink.configuration.Configuration
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.sink.{RichSinkFunction, SinkFunction}
import org.apache.flink.streaming.api.functions.{KeyedProcessFunction, ProcessFunction}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}
import org.apache.flink.util.Collector
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Put, Table}
import org.apache.hadoop.hbase.util.Bytes

import java.text.SimpleDateFormat
import java.time.Duration
import scala.collection.convert.ImplicitConversions.`iterable AsScalaIterable`
case class NC30(id:Long,consignee:String,consign_tel:String,final_total_amount:Double,order_status:Int,user_id:String,delivery_address:String,order_comment:String,out_trade_no:String,trade:String,create_time:Long,operate_time:Long,expire:String,tracking_no:String,parent_order_id:String,img_url:String,province_id:String,benfit:String,original:String,fee:String)
object NC30 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("topic")
      .setGroupId("console-consumer-8111")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")


    val cancelrate = OutputTag[(Long,Int,Int)]("cancelrate")
    val hbase = OutputTag[NC30]("hbase")
    val dataStream = data
      .filter(data=>{data.length>4 && data.startsWith("I") && !data.contains("id")})
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if (arr(i) == ""){
            arr(i) = "null"
          }
        }
        NC30(arr(1).toLong,arr(2),arr(3),arr(4).toDouble,arr(5).toInt,arr(6),arr(7),arr(8),arr(9),arr(10),new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(11)).getTime,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(12)).getTime,arr(13),arr(14),arr(15),arr(16),arr(17),arr(18),arr(19),arr(20))
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC30](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC30] {
        override def extractTimestamp(t: NC30, l: Long): Long = if(t.create_time>t.operate_time)t.create_time else t.operate_time
      }))
      .process(new ProcessFunction[NC30,(String,String,Int,Double)] {
        override def processElement(i: NC30, context: ProcessFunction[NC30, (String, String, Int,Double)]#Context, collector: Collector[(String, String, Int,Double)]): Unit = {
          if(i.order_status == 1003){
            context.output(cancelrate,(i.id,1,0))
            context.output(hbase,i)
          }else{
            context.output(cancelrate,(i.id,1,1))
            collector.collect((i.user_id,i.consignee,i.order_status,i.final_total_amount))
          }
        }
      })

    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()

    val top2userconsumption = dataStream
      .filter(data=>data._3 != 1005 && data._3 != 1006)
      .map(data=>(data._1,data._2,data._4))
      .keyBy(_._1)
      .sum(2)
      .keyBy(_=>true)
      .process(new KeyedProcessFunction[Boolean,(String,String,Double),String] {
        lazy val list = getRuntimeContext.getListState(new ListStateDescriptor[(String,String,Double)]("list",classOf[(String,String,Double)]))
        override def processElement(i: (String, String, Double), context: KeyedProcessFunction[Boolean, (String, String, Double), String]#Context, collector: Collector[String]): Unit = {
          val TopN = list.get().toList.sortBy(-_._3).take(2).mkString(",")
          collector.collect(s"[${TopN}]")
        }
      })

    top2userconsumption.addSink(new RedisSink[String](redis,new redis1("top2userconsumption")))
    top2userconsumption.print()

    val  cancel = dataStream
      .getSideOutput(cancelrate)
      .keyBy(_._1)
      .window(TumblingEventTimeWindows.of(Time.minutes(1)))
      .aggregate(new agg)
      .map(data=>{
        f"${data}%.1f"+"%"
      })

    cancel.addSink(new RedisSink[String](redis,new redis1("cancelrate")))
    cancel.print()

    val hh = dataStream
      .getSideOutput(hbase)
      .addSink(new ha)

    env.execute()
  }
  class redis1(key:String) extends RedisMapper[String] {
    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: String): String = key

    override def getValueFromData(t: String): String = t
  }
  class agg extends AggregateFunction[(Long,Int,Int),(Int,Int),Double] {
    override def createAccumulator(): (Int, Int) = (0,0)

    override def add(in: (Long, Int, Int), acc: (Int, Int)): (Int, Int) = (in._2+acc._1,in._3+acc._2)

    override def getResult(acc: (Int, Int)): Double = (acc._2/acc._1.toDouble)

    override def merge(acc: (Int, Int), acc1: (Int, Int)): (Int, Int) = ???
  }

  class ha extends RichSinkFunction[NC30]{
    var conn:Connection =_
    var table:Table =_
    override def open(parameters: Configuration): Unit = {
      val configuration = HBaseConfiguration.create()
      configuration.set("hbase.zookeeper.quorum","chenzepeng5,chenzepeng6,chenzepeng7")
      conn = ConnectionFactory.createConnection(configuration)
      table = conn.getTable(TableName.valueOf("shtd_result:order_info"))
    }


    override def invoke(value: NC30, context: SinkFunction.Context): Unit = {
      val put = new Put(Bytes.toBytes(value.id))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("id"),Bytes.toBytes(value.id))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("consignee"),Bytes.toBytes(value.consignee))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("consignee_tel"),Bytes.toBytes(value.consign_tel))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("final_total_amount"),Bytes.toBytes(value.final_total_amount))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("order_status"),Bytes.toBytes(value.order_status))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("user_id"),Bytes.toBytes(value.user_id))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("delivery_address"),Bytes.toBytes(value.delivery_address))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("order_comment"),Bytes.toBytes(value.order_comment))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("out_trade_no"),Bytes.toBytes(value.out_trade_no))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("trade_body"),Bytes.toBytes(value.out_trade_no))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("create_time"),Bytes.toBytes(value.create_time))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("operate_time"),Bytes.toBytes(value.operate_time))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("expire_time"),Bytes.toBytes(value.expire))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("tracking_no"),Bytes.toBytes(value.tracking_no))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("parent_order_id"),Bytes.toBytes(value.parent_order_id))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("img_url"),Bytes.toBytes(value.img_url))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("province_id"),Bytes.toBytes(value.province_id))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("benefit_reduce_amount"),Bytes.toBytes(value.benfit))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("original_total_amount"),Bytes.toBytes(value.original))
      put.addColumn(Bytes.toBytes("cf1"),Bytes.toBytes("feight_fee"),Bytes.toBytes(value.fee))
    }


  }
}
