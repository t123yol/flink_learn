package NationalContestQuestions

import NationalContestQuestions.NC02.{MyredisMapper, MyredisMapper1}
import NationalContestQuestions.NC04.StringToTime
import org.apache.flink.api.common.eventtime.WatermarkStrategy
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.util.Collector

import java.text.SimpleDateFormat
import java.util.Date
case class NC801(base_id:Int,temperature:Double,inputtime:Long)
object NC801 {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("environmentdata")
      .setGroupId("")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.readTextFile("input/1333")

   // val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")
    val dataStream = data
      .filter(data => data.length >1)
      .map(data =>{
        val arr = data.split(",")
        for(i <- 0 to arr.length-1){
          arr(i) = arr(i).replace("\"","").trim
          if(arr(i) == ""){
            arr(i) = "null"
          }
        }
        NC801(arr(1).toInt,arr(5).toDouble,StringToTime(arr(10)))
      })

    val result =  dataStream.assignAscendingTimestamps(_.inputtime)
      .keyBy(_.base_id)
      .process(new KeyedProcessFunction[Int,NC801,String] {
        //存储首次温度大于38.0的设备的时间
        lazy val lastTime = getRuntimeContext.getState(new ValueStateDescriptor[Long]("time",classOf[Long]))
        //存储温度
        lazy val lastTem = getRuntimeContext.getState(new ValueStateDescriptor[Double]("temperature",classOf[Double]))
        //存储预警状态，状态用true和false，true代表为已处于预警状态
        lazy val lastStat = getRuntimeContext.getState(new ValueStateDescriptor[Boolean]("state",classOf[Boolean]))
        override def processElement(i: NC801, context: KeyedProcessFunction[Int, NC801, String]#Context, collector: Collector[String]): Unit = {
          val currentTime: Long = i.inputtime     //储存现在的时间
          val currentTemp = i.temperature  //储存现在的时间

          //获取上一次检测的数据
          val lastTimestamp: Long = Option(lastTime.value()).getOrElse(0)   //获取上一次预警检测时间，首次进行时，避免空指针报错
          val lastTemperature = Option(lastTem.value()).getOrElse(0)
          val lastState = Option(lastStat.value()).getOrElse(false)     //获取上一次的状态，且默认状态为未预警

          if(currentTemp > 38.0){                                       //判断当前温度是否大于38.0
            if( lastTimestamp == 0L||currentTime - lastTimestamp >= 180000L  ){//如果是第一次或者时间差超过3分钟
                val warning = s"${i.base_id}-${timestampToDateStr(currentTime)},设备${i.base_id}连续三分钟温度高于38度请及时处理"
              collector.collect(warning)
                // // 更新状态，记录当前时间为最后触发时间，并设置预警已触发
                lastTime.update(currentTime)
                lastStat.update(true)
            }
          }else{
            //温度恢复正常，重置状态
            if(lastState){
              lastTime.update(currentTime)
              lastStat.update(false)
              lastTem.update(currentTemp)
            }
          }
        }
      })

       result.print()
    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").build()
    result.addSink(new RedisSink[String](redis,new MyredisMapper1("env_temperature_monitor")))
    env.execute()
  }
  def timestampToDateStr(timestamp: Long): String = {
    new SimpleDateFormat("yyyy-MM-dd HH:mm:ss").format(new Date(timestamp))
  }
}
//overloaded method value - with alternatives:
//  (x: Double)Double <and>
//  (x: Float)Float <and>
//  (x: Long)Long <and>
//  (x: Int)Long <and>
//  (x: Char)Long <and>
//  (x: Short)Long <and>
//  (x: Byte)Long
// cannot be applied to (AnyVal)
//            if( currentTime - lastTimestamp >= 180000  ){//如果是第一次或者时间差超过3分