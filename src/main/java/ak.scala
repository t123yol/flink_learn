import com.fasterxml.jackson.module.scala.DefaultScalaModule
import org.apache.flink.api.common.eventtime.{SerializableTimestampAssigner, WatermarkStrategy}
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.connector.kafka.source.KafkaSource
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer
import org.apache.flink.streaming.api.functions.{KeyedProcessFunction, ProcessFunction}
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.api.scala.function.{ProcessAllWindowFunction, ProcessWindowFunction}
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.util.Collector
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import org.apache.flink.streaming.api.functions.sink.{RichSinkFunction, SinkFunction, SocketClientSink}
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}
import java.net._
import java.io._
import java.sql.Timestamp
import java.text.SimpleDateFormat
import java.time.Duration
import org.apache.flink.streaming.api.scala._

case class we(cityname:String,temp:Double,time:Long)//定义一个we样例类,用于解决TOP10的需求
case class WindowResult(window_start: String, window_end: String, rankings:scala.collection.Seq[CityTemp])
case class CityTemp(rank: Int, city: String, temp: Double)

case class weather(cityname:String,weather:String,time:Long)//样例类，用于解决统计天气的需求

case class wd(cityname:String,WD:String,time:Long)//用于解决统计风向的需求

case class api(cityname:String,api:Int,time:Long)//用于解决统计空气质量的需求
object ak {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)
    //定义kafka的数据源配置
    val kafka = KafkaSource
      .builder()
      .setBootstrapServers("chenzepeng5:9092")
      .setTopics("weather_real")
      .setStartingOffsets(OffsetsInitializer.earliest())
      .setValueOnlyDeserializer(new SimpleStringSchema())
      .build()

    val data = env.fromSource(kafka,WatermarkStrategy.noWatermarks(),"KafkaSource")//获取kakfka的数据
    //格式转换,用于TopN10的数据
    val dataStream = data.map(data =>{
        val json = new ObjectMapper().readTree(data)

        we(
          cityname = json.get("cityname").asText(),
          temp = json.get("temp").asDouble(),
          time = new SimpleDateFormat("HH:mm").parse(json.get("time").asText()).getTime
        )
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[we](Duration.ofMinutes(1))
        .withTimestampAssigner(new SerializableTimestampAssigner[we] {
          override def extractTimestamp(t: we, l: Long): Long = t.time
        }))

    //处理得到每5分钟输出前10个温度最高的城市
    val top10 =  dataStream
      .windowAll(TumblingEventTimeWindows.of(Time.minutes(5)))//定义一个5分钟的全局事件窗口，这里采取不用key值的方法，将所有数据全都划分到一个分区里，保证数据的准确性
      .process(new ProcessAllWindowFunction[we,String,TimeWindow] {//窗口内的数据的处理
        override def process(context: Context, elements: Iterable[we], out: Collector[String]): Unit = {
          //下面2行代码需要pom.xml拉依赖，才能将样例类转换成json数据
          val mapper = new ObjectMapper()//调用对象和json转换的库
          mapper.registerModule(DefaultScalaModule)//指明用的是scala模块,默认是java,但java数据转换模块与scala不兼容
          //这里的去重逻辑是:相同城市，取其温度最高的那一条数据，也就是每个城市取其温度最高的那一条数据
          val top = elements.groupBy(_.cityname)
            .map { case (city, records) =>
              city -> records.maxBy(_.temp)
            }
            .values//values的作用是将每个城市温度最高的数据聚合到一起，方便后续排序
          val top10 =  top.toSeq.sortBy(-_.temp).take(10)//这里的
          val start = new SimpleDateFormat("HH:mm").format(context.window.getStart)
          val end = new SimpleDateFormat("HH:mm").format(context.window.getEnd)
          val rankings = top10.zipWithIndex.map { case (elem, idx) =>//zipWithIndex的作用是给列表中的元素依次分配下标
            CityTemp(rank = idx + 1, city = elem.cityname, temp = elem.temp)
          }
          val result = WindowResult(start, end, rankings)
          out.collect(mapper.writeValueAsString(result))//输出json格式的结果数据
//          out.collect(result.toString())//输出的是样例类，用于校验
        }
      })
      top10.print()

    //用于处理每5分钟输出一次天气情况的需求
    val dataStream1 = data
      .map(data =>{
        val json = new ObjectMapper().readTree(data)
        weather(
          cityname = json.get("cityname").asText(),
          weather = json.get("weather").asText(),
          time = new SimpleDateFormat("HH:mm").parse(json.get("time").asText()).getTime
        )
      })//格式转换，提取出所需的天气情况
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[weather](Duration.ofMinutes(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[weather] {
        override def extractTimestamp(t: weather, l: Long): Long = t.time
      }))
      .map(data=>(data.weather,1))//将数据，提取为（weather,1）主要是我认为cityname不需要
      .keyBy(_._1)//按照weather分组
      .window(TumblingEventTimeWindows.of(Time.minutes(5)))
      .sum(1)
      .map(data =>{
        val mapper = new ObjectMapper()
        mapper.registerModule(DefaultScalaModule)
        val result = Map(
          "weather" -> data._1,
          "count" -> data._2
        )//为了后续的json格式输出
        mapper.writeValueAsString(result)
      })
//      dataStream1.print()

    //用于统计每5分钟的风向情况
    val dataStream2 = data
      .map(data =>{
        val json = new ObjectMapper().readTree(data)
        wd(
          cityname = json.get("cityname").asText(),
          WD = json.get("WD").asText(),
          time = new SimpleDateFormat("HH:mm").parse(json.get("time").asText()).getTime
        )
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[wd](Duration.ofMinutes(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[wd] {
        override def extractTimestamp(t: wd, l: Long): Long = t.time
      }))
      .map(data =>(data.WD,1))
      .keyBy(_._1)
      .window(TumblingEventTimeWindows.of(Time.minutes(5)))
      .sum(1)
      .map(data =>{
        val mapper = new ObjectMapper()
        mapper.registerModule(DefaultScalaModule)
        val result = Map(
          "WD" -> data._1,
          "count" -> data._2
        )//为了后续的json格式输出
        mapper.writeValueAsString(result)
      })

//      dataStream2.print()

    val dataStream3 = data
      .map(data =>{
        val json = new ObjectMapper().readTree(data)
        api(
          cityname = json.get("cityname").asText(),
          api = json.get("aqi").asInt(),
          time = new SimpleDateFormat("HH:mm").parse(json.get("time").asText()).getTime
        )
      })
      .assignTimestampsAndWatermarks(WatermarkStrategy.forBoundedOutOfOrderness[api](Duration.ofMinutes(5))
      .withTimestampAssigner(new SerializableTimestampAssigner[api] {
        override def extractTimestamp(t: api, l: Long): Long = t.time
      }))
      .map(data =>(data.api,1))
      .keyBy(_._1)
      .window(TumblingEventTimeWindows.of(Time.minutes(5)))
      .sum(1)
      .map(data =>{
        val mapper = new ObjectMapper()
        mapper.registerModule(DefaultScalaModule)
        val result = Map(
          "aqi" -> data._1,
          "count" -> data._2
        )
        mapper.writeValueAsString(result)
      })
//      dataStream3.print()

    //redis部分
    val redis = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").setPassword("064095").setPort(6379).build()

    val sink1 = top10.addSink(new RedisSink[String](redis,new MyredisMapper1("Top10")))//将top10的数据写入redis

    val sink2 = dataStream1.addSink(new RedisSink[String](redis,new MyredisMapper1("weather")))//将统计天气情况的数据写入redis

    val sink3 = dataStream2.addSink(new RedisSink[String](redis,new MyredisMapper1("WD")))//将风向数据导入redis

    val sink4 = dataStream3.addSink(new RedisSink[String](redis,new MyredisMapper1("aqi")))//将空气质量导入redis

    env.execute()
  }
  class MyredisMapper1(key:String) extends RedisMapper[String]{
    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: String): String = key

    override def getValueFromData(t: String): String = t
  }

}
