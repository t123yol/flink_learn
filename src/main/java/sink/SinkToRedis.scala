package sink

import BoundedData.Event
import kafka.ClickSource
import org.apache.flink.api.common.restartstrategy.RestartStrategies
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.redis.RedisSink
import org.apache.flink.streaming.connectors.redis.common.config.FlinkJedisPoolConfig
import org.apache.flink.streaming.connectors.redis.common.mapper.{RedisCommand, RedisCommandDescription, RedisMapper}

object SinkToRedis {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val stream = env.addSource(new ClickSource)
//配置redis连接
    val sink = new FlinkJedisPoolConfig.Builder().setHost("chenzepeng5").build()
    stream.addSink(new RedisSink[Event](sink,new MyRedisMapper("clicks")))
    println("ok")
    env.execute()
  }
  //实现RedisMapper接口
  class MyRedisMapper(i:String) extends RedisMapper[Event]{
    override def getCommandDescription: RedisCommandDescription = new RedisCommandDescription(RedisCommand.SET)

    override def getKeyFromData(t: Event): String = i
    override def getValueFromData(t: Event): String = t.url
  }
}


