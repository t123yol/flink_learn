package Normal

import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.functions.{AggregateFunction, FlatJoinFunction}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.configuration.Configuration
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.sink.{RichSinkFunction, SinkFunction}
import org.apache.flink.streaming.api.functions.{KeyedProcessFunction, ProcessFunction}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.WindowFunction
import org.apache.flink.streaming.api.windowing.assigners.{SlidingEventTimeWindows, TumblingEventTimeWindows}
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}
import org.apache.flink.util.Collector
import org.apache.hadoop.hbase.{HBaseConfiguration, TableName}
import org.apache.hadoop.hbase.client.{Connection, ConnectionFactory, Put, Table}
import org.apache.hadoop.hbase.util.Bytes

import java.text.SimpleDateFormat
import java.time.Duration
case class info(order_id:Long,final_total_amount:Double,status:Int,create_time:Long,operate_time:Long)
case class detail(order_id:Long,sku_id:Long,create_time:Long)
case class One(order_id:Long,sku_id:Long,state:Int,final_total_amount:Double,operate_time:Long)
object One {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    //val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")
    val data = env.readTextFile("input/order_data.txt")
    val hbase = OutputTag[(Long,Int,Double)]("hbase")
    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()
    val dataStream = data
      .filter(data => {data.startsWith("I") && !data.contains("id") && data.length > 8})
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","")
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        info(arr(1).toLong,arr(4).toDouble,arr(5).toInt,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(11)).getTime,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(12)).getTime)
      }).assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[info](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[info] {
        override def extractTimestamp(t: info, l: Long): Long = if(t.operate_time > t.create_time) t.operate_time else t.create_time
      }))

    val dataStream1 = data
      .filter(data => {data.startsWith("D") && !data.contains("id") && data.length > 8})
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","")
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        detail(arr(2).toLong,arr(3).toLong,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(8)).getTime)
      }).assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[detail](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[detail] {
        override def extractTimestamp(t: detail, l: Long): Long = t.create_time
      }))

    val o = dataStream
      .join(dataStream1)
      .where(_.order_id)
      .equalTo(_.order_id)
      .window(TumblingEventTimeWindows.of(Time.days(2)))
      .apply(new FlatJoinFunction[info,detail,One] {
        override def join(in1: info, in2: detail, collector: Collector[One]): Unit = {
          collector.collect(One(in1.order_id,in2.sku_id,in1.status,in1.final_total_amount,in1.operate_time))
        }
      })

      .process(new ProcessFunction[One,(Long,Long)] {
        override def processElement(i: One, context: ProcessFunction[One, (Long, Long)]#Context, collector: Collector[(Long, Long)]): Unit = {
          if(i.state == 1006){
            collector.collect(i.order_id,i.sku_id)
          }else{
            context.output(hbase,(i.sku_id,i.state,i.final_total_amount))
          }
        }
      })

    val red = o
      .keyBy(_._2)
      .process(new KeyedProcessFunction[Long,(Long,Long),String] {
        lazy val state = getRuntimeContext.getState(new ValueStateDescriptor[Boolean]("state",classOf[Boolean]))
        lazy val count = getRuntimeContext.getState(new ValueStateDescriptor[Int]("count",classOf[Int]))
        override def processElement(i: (Long, Long), context: KeyedProcessFunction[Long, (Long, Long), String]#Context, collector: Collector[String]): Unit = {
          val last = Option(state.value()).getOrElse(false)
          val cou = Option(count.value()).getOrElse(0)
          if(cou >= 4 && last == false){
            state.update(true)
            count.update(cou+1)
            collector.collect(s"订单:${i._1},商品:${i._2},为异常订单请尽快处理！")
          }else{
            count.update(cou+1)
          }
        }
      })
     red.print()
//    red.addSink(new RedisSink[String](redis,new redis1("warning5order")))

    val hba = o
      .getSideOutput(hbase)
      .filter(data =>data._2 != 1003 && data._2!=1005)
      .map(data =>(data._1,data._3))
      .keyBy(_._1)
      .window(TumblingEventTimeWindows.of(Time.minutes(5)))
      .aggregate(new AggregateFunction[(Long,Double),(Double,Double,Double),(Double,Double,Double)] {//累加器(倒数第2个商品金额（上一次的商品总金额-上上一次的商品总金额），上一次的商品总金额，这一次的商品总金额)
        override def createAccumulator(): (Double, Double, Double) = (0,0,0)

        override def add(in: (Long, Double), acc: (Double, Double, Double)): (Double, Double, Double) = (acc._3-acc._2,acc._3,acc._3+in._2)

        override def getResult(acc: (Double, Double, Double)): (Double, Double, Double) = (acc._1,acc._2,acc._3)

        override def merge(acc: (Double, Double, Double), acc1: (Double, Double, Double)): (Double, Double, Double) = ???
      },new WindowFunction[(Double,Double,Double),(Long,Double,Double,String),Long,TimeWindow] {
        override def apply(key: Long, window: TimeWindow, input: Iterable[(Double, Double, Double)], out: Collector[(Long, Double, Double, String)]): Unit = {
          val (order_price,lastamount,amount) = input.last
          val time = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(window.getEnd)
          out.collect((key,order_price,amount,time))}
      })
      .addSink(new hbase1)


    env.execute()
  }
  class redis1(key:String) extends RedisMapper[String] {
    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: String): String = key

    override def getValueFromData(t: String): String = t
  }
  class hbase1 extends RichSinkFunction[(Long,Double,Double,String)]{
    var Conn:Connection =_
    var table:Table =_

    override def open(parameters: Configuration): Unit = {
      val configuration = HBaseConfiguration.create()
      configuration.set("hbase.zookeeper.quorum","chenzepeng5,chenzepeng6,chenzepeng7")
      Conn = ConnectionFactory.createConnection(configuration)
      table = Conn.getTable(TableName.valueOf("shtd_result:totalamount"))
    }

    override def invoke(value: (Long, Double, Double, String), context: SinkFunction.Context): Unit = {
      val put = new Put(Bytes.toBytes(value._1.toString))
      put.addColumn(Bytes.toBytes("cf"),Bytes.toBytes("order_price"),Bytes.toBytes(value._2.toString))
      put.addColumn(Bytes.toBytes("cf"),Bytes.toBytes("amount"),Bytes.toBytes(value._3.toString))
      put.addColumn(Bytes.toBytes("cf"),Bytes.toBytes("intime"),Bytes.toBytes(value._4))
      table.put(put)
    }
  }
}
