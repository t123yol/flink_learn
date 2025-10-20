package NationalContestQuestions

import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkGenerator, WatermarkGeneratorSupplier, WatermarkStrategy}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.api.scala.function._
import org.apache.flink.util.Collector

import java.text.SimpleDateFormat
import java.time.Duration
import scala.Some
import scala.util.Try
case class order_info(id:String,consignee:String,consignee_tel:String,final_total_amount:String,order_status:String,user_id:String,delivery_address:String,order_comment:String,out_trade_no:String,trade_body:String,create_time:String,operate_time:String,expire_time:String,tracking_no:String,parent_order_id:String,img_url:String,province_id:String,benefit_reduce_amount:String,original_total_amount:String,feight_fee:String)
case class order_detail(id:String,order_id:String,sku_id:String,sku_name:String,img_url:String,order_price:String,sku_num:String,create_time:String,source_type:String)
object TotalCustom1 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
//定义kafka数据发送源

    //redis数据接收源
    val stream1 = env.readTextFile("input/order_data.txt")
    val redisSink = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()

    val total = OutputTag[(String,String)]("total")
    val minute = OutputTag[(String,String)]("minute")

    val dataStream = stream1.assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[String](Duration.ofSeconds(5))
      .withTimestampAssigner(
        new SerializableTimestampAssigner[String] {
          override def extractTimestamp(t: String, l: Long): Long =
            new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(if (t.split(",")(12) > t.split(",")(11))t.split(",")(12) else t.split(",")(11)).getTime
        }
      )
    ).process(new ProcessFunction[String,String] {
      override def processElement(i: String, context: ProcessFunction[String, String]#Context, collector: Collector[String]): Unit = {
        println("time:"+(if (i.split(",")(12) > i.split(",")(11)) i.split(",")(12) else i.split(",")(11)))     //检验EventTime是多少
        val orderstatus = i.split(",")(5)
        println("ordersratus: " + orderstatus)
        val orderid =i.split(",")(1)

      }
    })





env.execute()
  }
}
