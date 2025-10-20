package NationalContestQuestions

import NationalContestQuestions.NC02.{MyredisMapper, MyredisMapper1}
import NationalContestQuestions.NC04.StringToTime
import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.functions.{ReduceFunction, RichFlatMapFunction}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.ListStateDescriptor
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.util.Collector

import java.time.Duration
import scala.collection.convert.ImplicitConversions.`iterable AsScalaIterable`
case class NC602(id:Long,order_id:Long,sku_id:Long,order_price:Long,sku_num:Int,create_time:Long)
object NC602 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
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

    val dataStream = data
      .filter(data => data.startsWith("D") && data.length > 4&& !data.contains("id"))
      .map(data => {
        val arr = data.split(",")
        for(i<-0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == "") {
            arr(i) = "null"
          }
        }
        NC602(arr(1).toLong,arr(2).sum,arr(3).toLong,arr(6).toLong,arr(7).toInt,StringToTime(arr(8)))
      }
      ).assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[NC602](Duration.ofSeconds(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[NC602] {
        override def extractTimestamp(t: NC602, l: Long): Long = t.create_time
      }))

    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").build()

    val TopAmount = dataStream
      .map(data => (data.sku_id,data.sku_num))
      .keyBy(_._1)
      .sum(1)
      .keyBy(_=>true)
      .flatMap(new TopNamount(3) )
      TopAmount.print()


    TopAmount.addSink(new RedisSink[String](redis,new MyredisMapper1("top3itemamount")))
    val TopNconsumption = dataStream
      .map(data=>(data.sku_id,data.sku_num*data.order_price))
      .keyBy(_._1)
      .sum(1)
      .keyBy(_=>true)
      .flatMap(new TopNconsumption(3))

     TopNconsumption.print()
  //  TopNconsumption.addSink(new RedisSink[String](redis,new MyredisMapper1("top3itemconsumption")))

    env.execute()
  }
  class TopNamount(i:Int) extends RichFlatMapFunction[(Long,Int),String] {
    lazy val list = getRuntimeContext.getListState(new ListStateDescriptor[(Long,Int)]("list",classOf[(Long,Int)]))
    override def flatMap(in: (Long, Int), collector: Collector[String]): Unit = {
      list.add(in)
      val TopN = list
        .get()
        .toList
        .sortBy(-_._2)
        .take(i)
        .map(data => s"${data._1}:${data._2.toFloat}")
        .mkString(",")

      collector.collect(s"[${TopN}]")
    }
  }
 class TopNconsumption(i:Int) extends RichFlatMapFunction[(Long,Long),String] {
   lazy val list = getRuntimeContext.getListState(new ListStateDescriptor[(Long,Long)]("list",classOf[(Long,Long)]))
   override def flatMap(in: (Long, Long), collector: Collector[String]): Unit = {
     list.add(in)
     val TopN = list
       .get()
       .toList
       .sortBy(-_._2)
       .take(i)

     val formattedTopN = TopN
       .map { case (sku_id, total_sales) =>
         val salesWithOneDecimal = f"$total_sales%.1f" // 保留一位小数
         s"$sku_id:$salesWithOneDecimal"
       }
       .mkString(",") // 将前3商品信息连接成字符串

     collector.collect(s"[${formattedTopN}]")
   }
 }
}
