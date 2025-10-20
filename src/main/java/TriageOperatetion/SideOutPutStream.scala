package TriageOperatetion

import BoundedData.Event
import kafka.ClickSource
import org.apache.flink.streaming.api.functions.ProcessFunction
import org.apache.flink.streaming.api.scala._
import org.apache.flink.util.Collector

object SideOutPutStream {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val stream = env.addSource(new ClickSource)
    //定义输出标签
    val maryTag = OutputTag[(String,String,Long)]("mary-tag")
    val bobtag = OutputTag[(String,String,Long)]("bob-tag")

    //按照不同用户的点击事件，进行分流操作
    val mary_stream = stream.filter(_.user == "Mary")
    val bob_stream = stream.filter(_.user == "Bob")
    val else_stream = stream.filter(data => data.user != "Mary" && data.user != "Bob")

    //使用测输出流进行分流操作
    val elsrstream = stream.process(new ProcessFunction[Event,Event]{
      override def processElement(i: Event, context: ProcessFunction[Event, Event]#Context, collector: Collector[Event]): Unit =
        {
          if(i.user == "Mary"){
            context.output(maryTag,(i.user,i.url,i.timestamp))
          }else if(i.user == "Bob"){
            context.output(bobtag,(i.user,i.url,i.timestamp))
          }else { collector.collect(i)}
        }
    })
    elsrstream.print("else")

    elsrstream.getSideOutput(maryTag).print("mary")
    elsrstream.getSideOutput(bobtag).print("bob")
    env.execute()
  }
}
