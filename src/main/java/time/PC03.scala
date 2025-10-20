package time

import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.ListStateDescriptor
import org.apache.flink.connector.jdbc.{JdbcConnectionOptions, JdbcExecutionOptions, JdbcSink, JdbcStatementBuilder}
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}
import org.apache.flink.util.Collector

import java.sql.PreparedStatement
import java.text.SimpleDateFormat
import java.time.Duration
import scala.collection.JavaConverters.seqAsJavaListConverter
import scala.collection.convert.ImplicitConversions.{`iterable AsScalaIterable`, `iterator asScala`}
case class info(id:Int,order_status:Int,create_time:Long,operate_time:Long)
case class detail(sku_id:Int,sku_num:Int,create_time:Long)
object PC03 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("order")
      .setGroupId("console-consumer-46272")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka, WatermarkStrategy.noWatermarks(), "KafkaSource")

    val dataStream = data
      .filter(data => data.length > 4 && data.startsWith("I") && !data.contains("id"))
      .map(data => {
        val arr = data.split(",")
        for (i <- 0 to arr.length - 1) {
          arr(i) = arr(i).replace("\"", "")
          if (arr(i) == "") {
            arr(i) = "null"
          }
        }
        info(arr(1).toInt, arr(5).toInt, new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(11)).getTime, new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(12)).getTime)
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[info](Duration.ofSeconds(5))
        .withTimestampAssigner(new SerializableTimestampAssigner[info] {
          override def extractTimestamp(t: info, l: Long): Long = if (t.operate_time > t.create_time) t.operate_time else t.create_time
        }))
      .filter(data => data.order_status != 1003 && data.order_status != 1005 && data.order_status != 1006)
      .map(data => (data.id, 1))
      .keyBy(_ => true)
      .sum(1)
      .map(_._2)

    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()

    dataStream.addSink(new RedisSink[Int](redis, new RedisMapper[Int] {
      override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

      override def getKeyFromData(t: Int): String = "totalcount"

      override def getValueFromData(t: Int): String = t.toString
    }))

    val de = data
      .filter(data => data.startsWith("D") && !data.contains("id") && data.length > 4)
      .map(data => {
        val arr = data.split(",")
        for (i <- 0 to arr.length - 1) {
          arr(i) = arr(i).replace("\"", "").trim
          if (arr(i) == "") {
            arr(i) = "null"
          }
        }
        detail(arr(3).toInt, arr(7).toInt, new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(8)).getTime)
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[detail](Duration.ofSeconds(5))
        .withTimestampAssigner(new SerializableTimestampAssigner[detail] {
          override def extractTimestamp(t: detail, l: Long): Long = t.create_time
        }))
      .map(data => (data.sku_id, data.sku_num))
      .keyBy(_._1)
      .sum(1)
      .keyBy(_ => true)
      .process(new KeyedProcessFunction[Boolean, (Int, Int), List[(Int, Int)]] {
        lazy val list = getRuntimeContext.getListState(new ListStateDescriptor[(Int,Int)]("list",classOf[(Int,Int)]))
        override def processElement(i: (Int, Int), context: KeyedProcessFunction[Boolean, (Int, Int), List[(Int, Int)]]#Context, collector: Collector[List[(Int, Int)]]): Unit = {
          list.add(i)
          val currentList = list.get().iterator().toList
          val updateList = currentList.groupBy(_._1).mapValues(_.map(_._2).sum).toList
          list.update(updateList.asJava)
          val topN = list.get().toList.sortBy(-_._2).take(3)
          collector.collect(topN)
        }
      })
    de.print()
    de.addSink(JdbcSink.sink(
      "INSERT INTO top3itemamount (product_id, amount) VALUES (?, ?) ON DUPLICATE KEY UPDATE amount = VALUES(amount)",
      new JdbcStatementBuilder[List[(Int,Int)]] {
        override def accept(t: PreparedStatement, u: List[(Int, Int)]): Unit = {
         for((produce_id,amount) <- u ){
           t.setInt(1,produce_id)
           t.setInt(2,amount)
         }
        }
      },new JdbcExecutionOptions.Builder()
        .withBatchSize(1000)
        .withBatchIntervalMs(100)
        .build()
      ,new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
        .withUrl("jdbc:mysql://chenzepeng5:3306/flink_data?useSSL=false")
        .withDriverName("com.mysql.jdbc.Driver")
        .withUsername("root")
        .withPassword("064095")
        .build()
    ))

    env.execute()
  }
}