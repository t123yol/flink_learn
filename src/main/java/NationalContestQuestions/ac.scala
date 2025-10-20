package NationalContestQuestions

import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema
import org.apache.flink.streaming.api.scala._

import java.text.SimpleDateFormat
import java.time.Duration

object ac {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
    //定义kafka数据源
    val source = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("console-consumer-1334")
      // 执行指令：kafka-consumer-groups.sh --bootstrap-server chenzepeng5:9092 --list
      //否则会报错：
      .setStartingOffsets(OffsetsInitializer.earliest)
      .setDeserializer(KafkaRecordDeserializationSchema.valueOnly(new SimpleStringSchema()))
      .build()

    val stream = env.fromSource(source,WatermarkStrategy.noWatermarks(),"KafkaSource")

    val dataStream =  stream
      .map(data => {
        val arr = data.split(",")
        if(arr.length >= 8 && arr(2).nonEmpty && arr(3).nonEmpty){
          if(arr(0) == "D"){
            order_detail(
              id = arr(1),
              order_id = arr(2),
              sku_id = arr(3),
              sku_name = arr(4),
              img_url = arr(5),
              order_price = arr(6),
              sku_num = arr(7),
              create_time = arr(8),
              source_type = arr(9)
            ).asInstanceOf} else {
            order_info(
              id = arr(1),
              consignee = arr(2),
              consignee_tel = arr(3),
              final_total_amount = arr(4),
              order_status = arr(5),
              delivery_address = arr(6),
              user_id = arr(7),
              order_comment = arr(8),
              out_trade_no = arr(9),
              trade_body = arr(10),
              create_time =arr(11),
              operate_time = arr(12),
              expire_time = arr(13),
              tracking_no = arr(14),
              parent_order_id = arr(15),
              img_url = arr(16),
              province_id = arr(17),
              benefit_reduce_amount = arr(18),
              original_total_amount = arr(19),
              feight_fee = arr(20)
            )
          }
        }else null}).filter(_!= null)
    


    env.execute()
  }
}
