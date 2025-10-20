package time

import org.apache.flink.api.common.state.ValueStateDescriptor
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.util.Collector

import java.text.SimpleDateFormat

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
