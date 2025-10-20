package NationalContestQuestions

import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.jdbc.{JdbcConnectionOptions, JdbcExecutionOptions, JdbcSink, JdbcStatementBuilder}
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.util.Collector
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}

import java.sql.PreparedStatement
import java.text.SimpleDateFormat
import java.time.Duration
case class NC01(id:Long,order_status:Int,final_total_amount:Double,create_time:Long,operate_time:Long,consignee:String,consignee_tel:String,feight_fee:Long)
object firstAlter {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
//定义kafka数据源
    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("console-consumer-74023")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()


    //定义退回完成的测输出流标签
    val refund = OutputTag[AnyVal]("refund")

    //定义mysql的测输出流标签
    val mysql = OutputTag[NC01]("mysql")

    //对数据进行格式转换
   val data = env.fromSource(kafka, WatermarkStrategy.noWatermarks(), "KafkaSource")
  //  val data = env.readTextFile("input/order_data.txt")
    val dataStream = data
      .filter(line => line.startsWith("I") && line.length > 4 && !line.contains("id"))  //过滤掉无用的数据
      .map(data => {
        val arr = data.split(",")
       for (i <- 0 to arr.length -1){
         arr(i) = arr(i).replace("\"","")
         if (arr(i) == ""){
           arr(i) = "null"
         }
       }
        NC01(arr(1).trim.toLong,arr(5).trim.toInt,arr(4).trim.toDouble,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(11)).getTime,new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(12)).getTime,arr(2).trim,arr(3).trim,arr(20).trim.toLong)
      }).filter(_ != null)

      //定义无序数据处理的水位线
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC01](Duration.ofSeconds(5))
        .withTimestampAssigner(new SerializableTimestampAssigner[NC01] {
          override def extractTimestamp(t:NC01, l: Long): Long = if (t.operate_time > t.create_time) t.operate_time else t.create_time
        }))


      //对数据进行筛选，将数据按照题目要求划分为两个测输出流和1个主流
      .process(new ProcessFunction[NC01,NC01] {
        override def processElement(i: NC01, context: ProcessFunction[NC01,NC01]#Context, collector: Collector[NC01]): Unit = {
          if(i.order_status == 1006){
            context.output(refund,i.order_status)
          }else if(i.order_status == 1003){
            context.output(mysql,i)
          }else collector.collect(i)
        }
      })

    //定义redis的数据接收源
    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").build()

    //对第一题的题目进行处理
    dataStream.filter(data => data.order_status != 1005)
      .map(data => data.final_total_amount)
      .keyBy(_=> true)
      .sum(0)
      .print()
     // .addSink(new RedisSink[Double](redis,new MyredisMapper("totalprice")))


    //按第二题的题目要求进行处理
    dataStream.getSideOutput(refund)
      .map(_.toString.toDouble)
      .keyBy( _ => true)
      .sum(0)
   //  .addSink(new RedisSink[Double](redis,new MyredisMapper("totalrefundordercount")))


    //按第三题的题目要求进行处理
       dataStream.getSideOutput(mysql)
         .addSink(JdbcSink.sink(
        "insert into order_info(id,consignee,consignee_tel,final_total_amount,feight_fee) values(?,?,?,?,?)",
        new JdbcStatementBuilder[NC01]{
          override def accept(t: PreparedStatement, u: NC01): Unit = {
            t.setLong(1,u.id)
            t.setString(2,u.consignee)
            t.setString(3,u.consignee_tel)
            t.setDouble(4,u.final_total_amount)
            t.setDouble(5,u.feight_fee)
          }
        }
           ,JdbcExecutionOptions.builder()
             .withBatchSize(1000)
             .withBatchIntervalMs(2000)
             .build()
           ,new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
          .withUrl("jdbc:mysql://chenzepeng5:3306/test?useSSL=false")
          .withUsername("root")
          .withPassword("064095")
          .withDriverName("com.mysql.jdbc.Driver")
          .build()
      ))

       env.execute()
  }
  class MyredisMapper(key:String) extends RedisMapper[Double]{


    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: Double): String = key

    override def getValueFromData(t: Double): String = t.toString
  }

}