package TwoNationalCompetition

import NationalContestQuestions.NC02.MyredisMapper
import NationalContestQuestions.NC04.StringToTime
import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.jdbc.{JdbcConnectionOptions, JdbcExecutionOptions, JdbcSink, JdbcStatementBuilder}
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}
import org.apache.flink.util.Collector

import java.sql.PreparedStatement
import java.time.Duration

case class NC10(id:Long,consignee:String,consignee_tel:String,final_total_amount:Double,order_status:Int,create_time:Long,operate_time:Long,feight_dee:String)
object NC10 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("console-consumer-22095")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")

   // val data = env.readTextFile("input/order_data.txt")
    val totalprice = OutputTag[(Long,Double)]("refund")
    val mysql = OutputTag[NC10]("mysql")
    val dataStream = data
      .filter(data =>{!data.contains("id")&&data.length>4&&data.startsWith("I")})
      .map(data=>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) =arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        NC10(arr(1).toLong,arr(2),arr(3),arr(4).toDouble,arr(5).toInt,StringToTime(arr(11)),StringToTime(arr(12)),arr(20))
      }).assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC10](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC10] {
        override def extractTimestamp(t: NC10, l: Long): Long = if(t.create_time > t.operate_time) t.create_time else t.operate_time
      }))

      .process(new ProcessFunction[NC10,NC10] {
        override def processElement(i: NC10, context: ProcessFunction[NC10, NC10]#Context, collector: Collector[NC10]): Unit = {
          if(i.order_status == 1006){
            context.output(totalprice,(i.id,i.final_total_amount))
          }else if(i.order_status == 1004){
            context.output(mysql,i)
          }else{
            collector.collect(i)
          }
        }
      })

    val redissink = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()
    val  redis = dataStream
      .filter(data => data.order_status != 1005)
      .map(data =>{(data.id , data.final_total_amount)})
      .keyBy(_=>true)
      .sum(1)
      .map(_._2.toString)
    // redis.addSink(new RedisSink[String](redissink,new redis1("totalprice")))

    redis.print("ok")

    val refund = dataStream
      .getSideOutput(totalprice)
      .map(data =>(data._1,data._2))
      .keyBy(_=>true)
      .sum(1)
      .map(_._2.toString)

    //  refund.addSink(new RedisSink[String](redissink,new redis1("totalrefundordercount")))

    refund.print("no")

    val shtd = dataStream
      .getSideOutput(mysql)
     .map(data => (data.id,data.consignee,data.consignee_tel,data.final_total_amount,data.feight_dee))
    shtd.addSink(JdbcSink.sink(
        "insert into order_info(id,consignee,consignee_tel,final_total_amount,feight_fee) values(?,?,?,?,?)",
        new JdbcStatementBuilder[(Long,String,String,Double,String)] {
          override def accept(t: PreparedStatement, u: (Long, String, String, Double, String)): Unit = {
            t.setLong(1,u._1)
            t.setString(2,u._2)
            t.setString(3,u._3)
            t.setDouble(4,u._4)
            t.setString(5,u._5)
          }
        },new JdbcExecutionOptions.Builder()
        .withBatchSize(1000)
        .withBatchIntervalMs(2000)
        .build()
      ,new JdbcConnectionOptions
        .JdbcConnectionOptionsBuilder()
          .withUrl("jdbc:mysql://chenzepeng5:3306/shtd_result?useSSL=false")
          .withDriverName("com.mysql.jdbc.Driver")
          .withUsername("root")
          .withPassword("064095")
          .build()
      ))
    shtd.print()
    env.execute()

  }
  class redis1(key:String) extends RedisMapper[String] {
    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: String): String = key

    override def getValueFromData(t: String): String = t
  }
}
