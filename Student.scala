/**
 * Entity class representing one student's academic record.
 *
 * @param studentId unique student identifier
 * @param name      student's name
 * @param department department in which the student is enrolled
 * @param semester  current semester
 * @param marks     marks obtained (0 to 100)
 */
case class Student(
    studentId: String,
    name: String,
    department: String,
    semester: Int,
    marks: Double
) extends Serializable
