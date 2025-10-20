package WaterMark

import BoundedData.Event
import org.apache.flink.streaming.api.functions.source.SourceFunction
import org.apache.flink.streaming.api.watermark.Watermark

import java.util.Calendar
import scala.util.Random

class ClickSourceWithTimestamp extends SourceFunction[Event]{
  //标志位
  var running = true
  override def run(sourceContext: SourceFunction.SourceContext[Event]): Unit ={
    //随机数生成器
    val random = new Random()
    //定义随机数范围
    val users  = Array("Mary","Alice","Bob","Cary")
    val urls = Array("./home","./cart","./fav","./prod?id = 1","./prod?id = 2","./prod?id = 3")
    //用标志位作为循环判断条件，不停地发出数据
    while (running){
      val event = Event(users(random.nextInt(users.length)),urls(random.nextInt(urls.length)),Calendar.getInstance.getTimeInMillis)
      //调用sourceContext的方法向下游发送数据,
      sourceContext.collectWithTimestamp(event,event.timestamp)
      //向下游直接发送水位线
      sourceContext.emitWatermark(new Watermark(event.timestamp - 1L))

      sourceContext.collect(event)
      Thread.sleep(1000)
    }
  }

  override def cancel(): Unit = ???
}
