package time

import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}
import org.apache.flink.util.Collector

import java.sql.Timestamp
import java.text.SimpleDateFormat
case class Change(machine_id:Long,state:String,start_time:Long)
object PC502 {
  def main(args: Array[String]): Unit = {

    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("ChangeRecord")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()
    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")

    val dataStream = data
      .filter(data =>{data.startsWith("C") && data.length>8})
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "0"
          }
        }
        Change(arr(2).toLong,arr(4),new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").parse(arr(5)).getTime)
      })
      .assignAscendingTimestamps(_.start_time)
      .filter(data => data.state == "预警")
      .keyBy(_.machine_id)
      .process(new pro)
      .addSink(new RedisSink[String](redis,new redis1))

    env.execute()
  }
  class pro extends KeyedProcessFunction[Long,Change,String] {
    lazy val state = getRuntimeContext.getState(new ValueStateDescriptor[Long]("state",classOf[Long]))
    override def processElement(i: Change, context: KeyedProcessFunction[Long, Change, String]#Context, collector: Collector[String]): Unit = {
      val last = Option(state.value()).getOrElse(0L)
      if(i.start_time - last > 30000){
        val time = new SimpleDateFormat("yyyy-MM-dd HH:mm:dd").format(i.start_time)
        val warnings = s"${i.machine_id},${time}:设备${i.machine_id}连续 30 秒为预警状态请尽快处理！"
        collector.collect(warnings)
        state.update(i.start_time)
      }
    }
  }

  class redis1 extends RedisMapper[String] {
    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: String): String = "warning30sMachine"

    override def getValueFromData(t: String): String = t
  }
}
