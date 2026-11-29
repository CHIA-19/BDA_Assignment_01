import org.apache.spark.{SparkConf, SparkContext}
import scala.io.Source
import scala.util.Try

/**
 * Student Academic Performance Analysis using Apache Spark RDDs.
 *
 * Run:
 *   sbt "run src/main/resources/students.csv"
 *
 * The CSV is read on the driver into a Scala collection, then parallelized
 * into an RDD. This directly demonstrates collection-to-RDD conversion.
 */
object StudentRDDAnalysis {

  private def parseStudent(line: String): Option[Student] = {
    val fields = line.split(",", -1).map(_.trim)
    if (fields.length != 5 || fields(0).equalsIgnoreCase("student_id")) {
      None
    } else {
      val semester = Try(fields(3).toInt).toOption
      val marks = Try(fields(4).toDouble).toOption
      for {
        sem <- semester
        score <- marks
        if sem > 0 && score >= 0.0 && score <= 100.0
      } yield Student(fields(0), fields(1), fields(2), sem, score)
    }
  }

  private def loadStudents(csvPath: String): Seq[Student] = {
    val source = Source.fromFile(csvPath, "UTF-8")
    try {
      source.getLines().flatMap(parseStudent).toVector
    } finally {
      source.close()
    }
  }

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf()
      .setAppName("Student Academic Performance Analysis")
      // Local mode is convenient for assignment demonstration.
      // Remove this line when submitting to a configured Spark cluster.
      .setMaster("local[*]")

    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    try {
      val csvPath =
        if (args.nonEmpty) args(0)
        else "src/main/resources/students.csv"

      // 1. Create multiple Student objects by loading the CSV into a collection.
      val studentCollection: Seq[Student] = loadStudents(csvPath)

      if (studentCollection.isEmpty) {
        throw new IllegalArgumentException(
          s"No valid student records found in: $csvPath"
        )
      }

      println(s"Number of records loaded: ${studentCollection.size}")

      // 2. Convert the Scala collection into an RDD.
      val studentsRDD = sc.parallelize(studentCollection, numSlices = 4)

      println("\\n========== ALL STUDENT RECORDS ==========")
      // collect() is an action: it triggers execution of the RDD lineage.
      studentsRDD.collect().sortBy(_.studentId).foreach(println)

      // 3(a). Filter students who scored more than 75.
      // filter() is a transformation; collect() is an action.
      val highScorersRDD = studentsRDD.filter(_.marks > 75.0)
      println("\\n========== STUDENTS WITH MARKS > 75 ==========")
      highScorersRDD.collect().sortBy(_.marks).reverse.foreach(println)

      // 3(b). Count students in each department.
      // map() and reduceByKey() are transformations; collect() is an action.
      val departmentCountsRDD = studentsRDD
        .map(student => (student.department, 1))
        .reduceByKey(_ + _)

      println("\\n========== STUDENT COUNT BY DEPARTMENT ==========")
      departmentCountsRDD.collect().sortBy(_._1).foreach {
        case (department, count) =>
          println(f"$department%-20s : $count%d")
      }

      // 3(c). Calculate average marks of all students.
      // aggregate() is an action. The tuple stores (sum of marks, number of students).
      val (totalMarks, studentCount) = studentsRDD.aggregate((0.0, 0L))(
        (acc, student) => (acc._1 + student.marks, acc._2 + 1),
        (left, right) => (left._1 + right._1, left._2 + right._2)
      )
      val averageMarks =
        if (studentCount == 0) 0.0 else totalMarks / studentCount

      println(f"\\nAverage marks of all students: $averageMarks%.2f")

      // 3(d). Identify the student with the highest marks.
      // takeOrdered() is an action; ordering by negative marks gives descending marks.
      val topper = studentsRDD.takeOrdered(1)(Ordering.by[Student, Double](
        student => -student.marks
      ))
      println("\\n========== STUDENT WITH HIGHEST MARKS ==========")
      topper.foreach(println)

      // 4. Demonstrate transformations versus actions.
      println("\\n========== TRANSFORMATION / ACTION DEMONSTRATION ==========")
      val transformedRDD = studentsRDD
        .filter(_.marks >= 60.0)              // transformation (lazy)
        .map(s => (s.department, s.marks))   // transformation (lazy)

      println("Transformations defined: filter() and map().")
      println("No result is computed until an action is called.")
      println(s"Action count() result: ${transformedRDD.count()}")

      // 5. Demonstrate lazy evaluation explicitly.
      println("\\n========== LAZY EVALUATION ==========")
      val lazyRDD = studentsRDD.map { student =>
        println(s"Mapping record on executor: ${student.studentId}")
        student.marks
      }
      println("RDD map transformation has been defined; the map has not run yet.")
      println("Calling first() below is an action and triggers computation.")
      println(s"First marks value: ${lazyRDD.first()}")

      // 6. Print Spark's RDD lineage / dependency information (DAG view).
      println("\\n========== RDD LINEAGE / DEBUG STRING ==========")
      println(departmentCountsRDD.toDebugString)

      println("\\n========== ASSIGNMENT COMPLETED ==========")
    } finally {
      sc.stop()
    }
  }
}
